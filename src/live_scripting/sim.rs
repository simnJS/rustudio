//! Seeded simulation of two people editing one script in Team Create (#347).
//!
//! The clients are the real [`LiveScriptingState`] and [`DraftStore`], called in the
//! order `cloud_ui` calls them. The server is a model that orders operations and holds
//! only what the client code already relies on. Two of its behaviours are estimates,
//! never observed on Roblox's server: `Source` property updates and events travel on
//! separate queues (so either can be late), and a peer's session is told of an atomic
//! update as an ordinary operation.
//!
//! One known limit, met about once in 100,000 seeds and in none of those run here: when a
//! peer deletes part of what a dropped session had sent, the server's text cannot tell which
//! part it had taken, and the rest may be sent twice. It is never lost.

use super::*;
use crate::live_drafts::DraftStore;
use rustudio_net::jupiter::{apply_atoms, diff_to_atoms, transform_lists};
use std::collections::{BTreeMap, HashSet, VecDeque};

const SCRIPT: u64 = 7;
const GUID: &str = "{SIM}";
const START: &str = "local a = 1\nlocal b = 2\nprint(a + b)\n";

struct Rng(u64);

impl Rng {
    /// SplitMix64.
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

enum ToServer {
    Begin(i32),
    End(i32),
    Op(i32, String),
    Atomic { request: i64, base: String, text: String },
}

enum ToClient {
    Opened(i32, String),
    Op(i32, String),
    Kick(i32),
    Response(i64, u32),
}

/// The server's end of one Jupiter link.
#[derive(Default)]
struct Link {
    sent: u64,
    received: u64,
    unacked: Vec<JupiterOp>,
}

impl Link {
    fn push(&mut self, atoms: Vec<Atom>) -> String {
        let op = JupiterOp { atoms, timestamps: Timestamps { local: self.sent, remote: self.received } };
        self.sent += 1;
        self.unacked.push(op.clone());
        op.to_json()
    }
}

struct Server {
    text: String,
    links: BTreeMap<(usize, i32), Link>,
}

struct Client {
    ls: LiveScriptingState,
    drafts: DraftStore,
    script: Ref,
    /// The document's `Source`, which the editor shows.
    doc: String,
    /// The change journal has an edit the next poll sends.
    marked: bool,
    tab: bool,
    /// The tab is the one drawn (a tab behind another one is not).
    shown: bool,
    /// The person was told that the server refuses the edits of this script.
    told: bool,
    now: Instant,
    up: VecDeque<ToServer>,
    events: VecDeque<ToClient>,
    sources: VecDeque<String>,
}

impl Client {
    fn new(text: &str, now: Instant) -> Self {
        // Live Scripting never makes a draft, so nothing is written there.
        let mut drafts = DraftStore::new(std::env::temp_dir().join("rustudio-live-scripting-sim-unused"));
        drafts.register(SCRIPT, Some(GUID), text.into()).unwrap();
        Self {
            ls: LiveScriptingState::new(),
            drafts,
            script: Ref::new(),
            doc: text.into(),
            marked: false,
            tab: false,
            shown: false,
            told: false,
            now,
            up: VecDeque::new(),
            events: VecDeque::new(),
            sources: VecDeque::new(),
        }
    }

    fn send_atomic(&mut self, request: i64, base: String, text: String) {
        self.up.push_back(ToServer::Atomic { request, base, text });
    }

    /// `cloud_ui::send_live_edits`, for `LiveOp::Source`.
    fn flush(&mut self) {
        if !std::mem::take(&mut self.marked) {
            return;
        }
        let text = self.doc.clone();
        let base = self.drafts.source(SCRIPT).map(str::to_string);
        match self.ls.plan_local_source_edit(Some(self.script), SCRIPT, Some(GUID), &text, base.as_deref(), true, self.now) {
            LocalSourceAction::SendOtOp { session_id, op_json, .. } => {
                self.up.push_back(ToServer::Op(session_id, op_json));
                self.drafts.receive(SCRIPT, text);
            }
            LocalSourceAction::Buffered => {}
            LocalSourceAction::SendAtomic { request, base, text, .. } => self.send_atomic(request, base, text),
            LocalSourceAction::SendPropertyFallback { .. } => panic!("the script has a ScriptGuid"),
        }
    }

    /// `cloud_ui::live_script_opened`, called for each frame that draws the tab.
    fn draw_tab(&mut self) {
        let base = self.drafts.source(SCRIPT).map(str::to_string);
        if let Some(plan) = self.ls.ensure_tab_opened(self.script, SCRIPT, GUID, &self.doc, base.as_deref(), self.now) {
            self.up.push_back(ToServer::Begin(plan.session_id));
        }
    }

    /// `cloud_ui::live_script_closed`.
    fn close_tab(&mut self) {
        self.tab = false;
        self.shown = false;
        let close = self.ls.close_tab(self.script);
        if let Some(sid) = close.send_end_edit {
            self.up.push_back(ToServer::End(sid));
        }
    }

    /// The per-frame call at the end of `cloud_ui::poll_live_team_create`.
    fn run_sessions(&mut self) {
        let up = &mut self.up;
        let refused = self.ls.run_sessions(self.now, |name, args| {
            let sid = match args[0] {
                PropValue::Int(sid) => sid as i32,
                _ => return Ok(()),
            };
            up.push_back(if name == "BeginEdit" { ToServer::Begin(sid) } else { ToServer::End(sid) });
            Ok(())
        });
        self.told |= !refused.is_empty();
    }

    /// A replicated `ChangeProperty("Source")`.
    fn receive_source(&mut self, source: String) {
        if self.ls.on_server_source_property(SCRIPT, Some(self.script), &source) {
            self.drafts.receive(SCRIPT, source.clone());
        }
        self.doc = self.ls.keep_local_source_over_replicated(SCRIPT, self.script, None).unwrap_or(source);
    }

    /// A `LiveScriptingService` event.
    fn receive_event(&mut self, event: ToClient) {
        match event {
            ToClient::Opened(sid, source) => {
                let Some(action) = self.ls.on_opened_with_source(sid, source) else { return };
                let mut synced = action.server_source;
                if let Some(op) = action.opened.pending_op {
                    self.up.push_back(ToServer::Op(sid, op.to_json()));
                    synced = action.opened.text.clone();
                }
                self.drafts.receive(SCRIPT, synced);
                self.doc = action.opened.text;
            }
            ToClient::Op(sid, json) => {
                let op = JupiterOp::from_json(&json).unwrap();
                if let Some(action) = self.ls.on_remote_operation(sid, &op) {
                    self.drafts.receive(SCRIPT, action.new_text.clone());
                    if action.changed {
                        self.doc = action.new_text;
                    }
                }
            }
            ToClient::Kick(sid) => {
                let doc = self.doc.clone();
                self.ls.on_kicked_or_failed(sid, "User not in session", Some(&doc), self.now);
            }
            ToClient::Response(request, status) => {
                use AtomicResponseOutcome as O;
                match self.ls.on_atomic_update_response(request, status, Some(self.script), Some(GUID), self.now) {
                    Some(O::Confirmed { text, follow_up, .. }) => {
                        self.drafts.confirmed(SCRIPT, text);
                        if let Some(f) = follow_up {
                            self.send_atomic(f.request, f.base, f.text);
                        }
                    }
                    Some(O::RebaseAndRetry { new_server_base, merged_text, request, .. }) => {
                        self.drafts.receive(SCRIPT, new_server_base.clone());
                        self.doc = merged_text.clone();
                        self.send_atomic(request, new_server_base, merged_text);
                    }
                    Some(O::DeferredToOtSession { .. }) => {}
                    Some(
                        O::RejectedLiveAuto { deferred_server_source, .. }
                        | O::RejectedDraft { deferred_server_source, .. },
                    ) => {
                        if let Some(source) = deferred_server_source {
                            self.drafts.receive(SCRIPT, source);
                        }
                    }
                    None => {}
                }
            }
        }
    }
}

struct World {
    rng: Rng,
    /// The server refuses a session or an update now and then.
    refusals: bool,
    server: Server,
    clients: [Client; 2],
    typed: HashSet<char>,
    deleted: HashSet<char>,
    next_char: u32,
    trace: Vec<String>,
}

impl World {
    fn new(seed: u64) -> Self {
        let now = Instant::now();
        Self {
            rng: Rng(seed),
            refusals: true,
            server: Server { text: START.into(), links: BTreeMap::new() },
            clients: [Client::new(START, now), Client::new(START, now)],
            typed: HashSet::new(),
            deleted: HashSet::new(),
            next_char: 0x4e00,
            trace: Vec::new(),
        }
    }

    fn note(&mut self, line: String) {
        self.trace.push(line);
    }

    /// Tells every client of the server's new text: a session by an operation (the
    /// author's session by an empty one, its acknowledgement), the property to all.
    fn publish(&mut self, author: Option<(usize, i32)>, atoms: &[Atom]) {
        for (&key, link) in &mut self.server.links {
            let atoms = if Some(key) == author { Vec::new() } else { atoms.to_vec() };
            let json = link.push(atoms);
            self.clients[key.0].events.push_back(ToClient::Op(key.1, json));
        }
        for c in &mut self.clients {
            c.sources.push_back(self.server.text.clone());
        }
    }

    fn server_step(&mut self, who: usize) {
        let Some(message) = self.clients[who].up.pop_front() else { return };
        match message {
            ToServer::Begin(sid) => {
                if self.refusals && self.rng.chance(10) {
                    self.note(format!("server refuses session {sid} of {who}"));
                    self.clients[who].events.push_back(ToClient::Kick(sid));
                } else {
                    self.server.links.insert((who, sid), Link::default());
                    self.clients[who].events.push_back(ToClient::Opened(sid, self.server.text.clone()));
                }
            }
            ToServer::End(sid) => {
                self.server.links.remove(&(who, sid));
            }
            ToServer::Op(sid, json) => {
                let op = JupiterOp::from_json(&json).unwrap();
                let Some(link) = self.server.links.get_mut(&(who, sid)) else {
                    self.note(format!("server drops an operation of {who}: not in session {sid}"));
                    self.clients[who].events.push_back(ToClient::Kick(sid));
                    return;
                };
                link.unacked.retain(|q| q.timestamps.local >= op.timestamps.remote);
                let mut atoms = op.atoms;
                for queued in &mut link.unacked {
                    let (q, a) = transform_lists(&queued.atoms, &atoms, true);
                    queued.atoms = q;
                    atoms = a;
                }
                link.received += 1;
                self.server.text = apply_atoms(&self.server.text, &atoms);
                self.publish(Some((who, sid)), &atoms);
            }
            ToServer::Atomic { request, base, text } => {
                let status = match base == self.server.text {
                    _ if self.refusals && self.rng.chance(5) => 3,
                    true => 0,
                    false => 2,
                };
                self.note(format!("server answers {status} to atomic {request} of {who}"));
                if status == 0 {
                    let atoms = diff_to_atoms(&base, &text);
                    self.server.text = text;
                    self.publish(None, &atoms);
                }
                self.clients[who].events.push_back(ToClient::Response(request, status));
            }
        }
    }

    fn type_at(&mut self, who: usize, at: usize) {
        let c = char::from_u32(self.next_char).unwrap();
        self.next_char += 1;
        self.typed.insert(c);
        self.note(format!("{who} types {c} at {at}"));
        let client = &mut self.clients[who];
        let byte = client.doc.char_indices().nth(at).map_or(client.doc.len(), |(i, _)| i);
        client.doc.insert(byte, c);
        client.marked = true;
    }

    fn edit(&mut self, who: usize) {
        let mut chars: Vec<char> = self.clients[who].doc.chars().collect();
        let at = self.rng.below(chars.len() + 1);
        if self.rng.chance(20) && at < chars.len() {
            let end = (at + 1 + self.rng.below(3)).min(chars.len());
            let gone: String = chars.drain(at..end).collect();
            self.deleted.extend(gone.chars());
            self.note(format!("{who} deletes {gone:?}"));
        } else {
            return self.type_at(who, at);
        }
        self.clients[who].doc = chars.into_iter().collect();
        self.clients[who].marked = true;
    }

    /// One frame, in `cloud_ui`'s order: local edits leave, then what arrived is read,
    /// then the interface runs.
    fn frame(&mut self, who: usize, busy: bool) {
        self.clients[who].now += Duration::from_millis(self.rng.below(400) as u64);
        self.clients[who].flush();
        if busy {
            for _ in 0..self.rng.below(3) {
                if self.rng.chance(50) {
                    if let Some(event) = self.clients[who].events.pop_front() {
                        self.clients[who].receive_event(event);
                    }
                } else if let Some(source) = self.clients[who].sources.pop_front() {
                    self.clients[who].receive_source(source);
                }
            }
        } else {
            while let Some(event) = self.clients[who].events.pop_front() {
                self.clients[who].receive_event(event);
            }
            while let Some(source) = self.clients[who].sources.pop_front() {
                self.clients[who].receive_source(source);
            }
        }
        self.clients[who].run_sessions();
        if busy {
            if self.rng.chance(40) {
                self.edit(who);
            }
            match self.rng.below(100) {
                0..=5 if !self.clients[who].tab => {
                    self.note(format!("{who} opens the tab"));
                    self.clients[who].tab = true;
                    self.clients[who].shown = true;
                }
                0..=5 => {
                    self.note(format!("{who} closes the tab"));
                    self.clients[who].close_tab();
                }
                6..=9 if self.clients[who].tab => {
                    self.clients[who].shown = !self.clients[who].shown;
                    self.note(format!("{who} tab shown: {}", self.clients[who].shown));
                }
                _ => {}
            }
        }
        if self.clients[who].shown {
            self.clients[who].draw_tab();
        }
    }

    /// The server ends `who`'s session on its own.
    fn kick(&mut self, who: usize) {
        let Some(&key) = self.server.links.keys().find(|k| k.0 == who) else { return };
        self.server.links.remove(&key);
        self.note(format!("server kicks {who} from session {}", key.1));
        self.clients[who].events.push_back(ToClient::Kick(key.1));
    }

    /// The connection drops and the place is joined again. What the client still counts as
    /// unconfirmed stops the automatic reconnection and stays in the local copy, which the
    /// person is told of; it does not count as lost.
    fn reconnect(&mut self, who: usize) {
        self.note(format!("{who} reconnects"));
        let old = &self.clients[who];
        if old.marked || old.ls.has_unconfirmed_edits() || !old.up.is_empty() {
            let kept: Vec<char> = old.doc.chars().filter(|c| !self.server.text.contains(*c)).collect();
            self.deleted.extend(kept);
        }
        let now = old.now;
        self.server.links.retain(|k, _| k.0 != who);
        self.clients[who] = Client::new(&self.server.text, now);
    }

    fn settle(&mut self) -> Result<(), String> {
        for _ in 0..200 {
            for who in 0..2 {
                self.frame(who, false);
                while !self.clients[who].up.is_empty() {
                    self.server_step(who);
                }
            }
        }
        let server = &self.server.text;
        for (who, c) in self.clients.iter().enumerate() {
            if !c.tab && !c.ls.ot_sessions.is_empty() {
                return Err(format!("client {who} has a session and no tab"));
            }
            if c.ls.has_unconfirmed_edits() {
                return Err(format!("client {who} still holds an edit with nothing on its way"));
            }
            let lost: String = self.typed.iter().filter(|t| !self.deleted.contains(t) && c.doc.contains(**t) && !server.contains(**t)).collect();
            if !lost.is_empty() {
                return Err(format!("the server never got {lost:?}, which client {who} shows"));
            }
        }
        let lost: String = self.typed.iter().filter(|t| !self.deleted.contains(t) && !server.contains(**t)).collect();
        if !lost.is_empty() {
            return Err(format!("{lost:?} is gone from everywhere"));
        }
        let twice: String = self.typed.iter().filter(|t| server.matches(**t).count() > 1).collect();
        if !twice.is_empty() {
            return Err(format!("{twice:?} is there more than once"));
        }
        for (who, c) in self.clients.iter().enumerate() {
            if &c.doc != server {
                return Err(format!("client {who} shows\n{:?}\nthe server has\n{server:?}", c.doc));
            }
        }
        Ok(())
    }
}

fn run(seed: u64) -> Result<(), String> {
    let mut w = World::new(seed);
    let steps = 20 + w.rng.below(120);
    for _ in 0..steps {
        let who = w.rng.below(2);
        match w.rng.below(100) {
            0..=49 => w.frame(who, true),
            50..=96 => w.server_step(who),
            97..=98 => w.kick(who),
            _ => w.reconnect(who),
        }
    }
    w.settle().map_err(|e| format!("seed {seed}: {e}\n{}", w.trace.join("\n")))
}

#[test]
fn two_people_typing_lose_nothing() {
    let seeds = std::env::var("RUSTUDIO_SIM_SEEDS").ok().and_then(|s| s.parse().ok()).unwrap_or(3000u64);
    let mut failures: Vec<String> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4).map(|n| scope.spawn(move || (n..seeds).step_by(4).filter_map(|seed| run(seed).err()).collect::<Vec<_>>())).collect();
        workers.into_iter().flat_map(|w| w.join().unwrap()).collect()
    });
    failures.sort_by_key(String::len);
    assert!(failures.is_empty(), "{} of {seeds} seeds failed; the shortest:\n{}", failures.len(), failures[0]);
}

/// Two people on [`START`] and a server that refuses nothing on its own.
fn calm() -> World {
    World { refusals: false, ..World::new(0) }
}

impl World {
    /// `who` types at `at`, and it leaves.
    fn send_at(&mut self, who: usize, at: usize) {
        self.type_at(who, at);
        self.clients[who].flush();
    }

    /// `who` opens the tab and has a session.
    fn join(&mut self, who: usize) {
        self.clients[who].tab = true;
        self.clients[who].shown = true;
        self.clients[who].draw_tab();
        self.server_step(who);
        self.hear(who);
    }

    /// `who` reads the events that arrived, but no property.
    fn hear(&mut self, who: usize) {
        while let Some(event) = self.clients[who].events.pop_front() {
            self.clients[who].receive_event(event);
        }
    }
}

#[test]
fn an_update_refused_before_the_peers_text_arrives_is_sent_again() {
    let mut w = calm();
    w.send_at(1, 0);
    w.server_step(1);
    w.send_at(0, 20);
    w.type_at(0, 30);
    w.server_step(0);
    w.settle().unwrap();
}

#[test]
fn an_update_refused_for_another_reason_is_sent_again() {
    let mut w = calm();
    w.send_at(0, 20);
    w.clients[0].up.clear();
    w.clients[0].events.push_back(ToClient::Response(1, 3));
    w.settle().unwrap();
}

#[test]
fn an_update_without_an_answer_is_sent_again() {
    let mut w = calm();
    w.send_at(0, 20);
    w.send_at(0, 30);
    w.clients[0].up.clear();
    std::thread::sleep(Duration::from_millis(2));
    w.clients[0].ls.prune_timed_out_commits(Duration::from_millis(1));
    w.settle().unwrap();
}

#[test]
fn an_update_taken_without_an_answer_is_not_repeated() {
    let mut w = calm();
    w.send_at(0, 20);
    w.send_at(0, 30);
    w.server_step(0);
    w.clients[0].events.clear();
    std::thread::sleep(Duration::from_millis(2));
    w.clients[0].ls.prune_timed_out_commits(Duration::from_millis(1));
    w.settle().unwrap();
}

#[test]
fn an_update_that_could_not_be_queued_still_counts_as_unsent() {
    let mut w = calm();
    w.send_at(0, 20);
    w.clients[0].up.clear();
    w.clients[0].ls.rollback_atomic_send(1);
    assert!(w.clients[0].ls.has_unconfirmed_edits());
    w.settle().unwrap();
}

#[test]
fn a_peers_change_after_ours_is_shown_when_only_the_property_told_of_it() {
    let mut w = calm();
    w.send_at(0, 20);
    w.server_step(0);
    w.clients[1].receive_source(w.server.text.clone());
    w.send_at(1, 0);
    w.server_step(1);
    while let Some(source) = w.clients[0].sources.pop_front() {
        w.clients[0].receive_source(source);
    }
    w.settle().unwrap();
}

#[test]
fn a_peers_change_that_covers_ours_is_shown() {
    let mut w = calm();
    for (who, gone) in [(1, "print(a + b)"), (0, "print")] {
        w.clients[who].doc = START.replace(gone, "");
        w.clients[who].marked = true;
        w.clients[who].flush();
    }
    w.server_step(1);
    w.server_step(0);
    let source = w.clients[0].sources.pop_front().unwrap();
    w.clients[0].receive_source(source);
    w.settle().unwrap();
}

#[test]
fn a_tab_opened_over_a_refused_update_keeps_the_peers_change() {
    let mut w = calm();
    w.send_at(1, 0);
    w.server_step(1);
    w.send_at(0, 20);
    w.server_step(0);
    w.clients[0].tab = true;
    w.clients[0].shown = true;
    w.clients[0].draw_tab();
    let source = w.clients[0].sources.pop_front().unwrap();
    // As when the peer's text arrives while the update is on its way.
    w.clients[0].ls.deferred_server_sources.insert(SCRIPT, source);
    w.settle().unwrap();
}

#[test]
fn an_edit_the_server_drops_as_the_tab_closes_is_sent_again() {
    let mut w = calm();
    w.join(0);
    w.kick(0);
    w.send_at(0, 20);
    w.clients[0].close_tab();
    w.settle().unwrap();
}

#[test]
fn an_edit_in_a_tab_behind_another_one_is_sent_after_a_kick() {
    let mut w = calm();
    w.join(0);
    w.kick(0);
    w.send_at(0, 20);
    w.clients[0].shown = false;
    w.settle().unwrap();
}

#[test]
fn only_typing_that_never_left_counts_as_unsent() {
    let mut w = calm();
    let unsent = |w: &World| !w.clients[0].ls.unsent_scripts().is_empty();
    // One update on its way is a normal round trip; what is typed behind it waits.
    w.send_at(0, 20);
    assert!(!unsent(&w));
    w.send_at(0, 21);
    assert!(unsent(&w));
    w.settle().unwrap();
    // The same for an open tab, whose edits leave at once.
    w.join(0);
    w.send_at(0, 22);
    assert!(!unsent(&w) && w.clients[0].ls.has_unconfirmed_edits());
    w.kick(0);
    w.hear(0);
    assert!(unsent(&w));
    w.settle().unwrap();
}

#[test]
fn a_session_that_never_opens_is_asked_for_again() {
    let mut w = calm();
    w.clients[0].tab = true;
    w.clients[0].shown = true;
    w.clients[0].draw_tab();
    w.send_at(0, 20);
    w.clients[0].up.clear();
    w.clients[0].run_sessions();
    w.clients[0].now += Duration::from_secs(61);
    w.settle().unwrap();
}

#[test]
fn a_peers_change_the_closing_tab_had_not_reached_is_shown() {
    let mut w = calm();
    w.join(0);
    w.send_at(1, 0);
    w.server_step(1);
    let source = w.clients[0].sources.pop_front().unwrap();
    w.clients[0].receive_source(source);
    w.clients[0].close_tab();
    w.settle().unwrap();
}

/// Client 0 closes its tab with nothing to send, after an update refused for a peer's change
/// it has not shown.
fn refused_taken_back_and_closed() -> World {
    let mut w = calm();
    w.send_at(1, 0);
    w.server_step(1);
    w.send_at(0, 20);
    w.server_step(0);
    w.clients[0].tab = true;
    w.clients[0].shown = true;
    w.clients[0].draw_tab();
    let source = w.clients[0].sources.pop_front().unwrap();
    // As when the peer's text arrives while the update is on its way.
    w.clients[0].ls.deferred_server_sources.insert(SCRIPT, source);
    w.clients[0].doc = START.into();
    w.clients[0].marked = true;
    w.deleted.extend(w.typed.iter().filter(|c| !w.server.text.contains(**c)));
    w.clients[0].flush();
    w.hear(0);
    w.clients[0].close_tab();
    w
}

#[test]
fn a_peers_change_that_refused_ours_is_shown_after_the_tab_closes() {
    refused_taken_back_and_closed().settle().unwrap();
}

#[test]
fn typing_after_the_tab_closes_keeps_the_peers_change_that_refused_ours() {
    let mut w = refused_taken_back_and_closed();
    w.send_at(0, 30);
    w.settle().unwrap();
}

#[test]
fn a_peers_change_is_shown_when_the_tab_closes_while_rejoining() {
    for drawn in [true, false] {
        let mut w = calm();
        w.join(0);
        w.kick(0);
        w.hear(0);
        w.send_at(1, 0);
        w.server_step(1);
        let source = w.clients[0].sources.pop_front().unwrap();
        w.clients[0].receive_source(source);
        w.clients[0].now += Duration::from_secs(1);
        if drawn {
            w.clients[0].draw_tab();
        } else {
            w.clients[0].run_sessions();
        }
        assert!(w.clients[0].ls.ot_session(w.clients[0].script).unwrap().is_joining());
        w.clients[0].close_tab();
        w.settle().unwrap();
    }
}

#[test]
fn a_server_that_refuses_every_session_is_reported_once() {
    let mut w = calm();
    w.send_at(0, 20);
    w.clients[0].up.clear();
    w.clients[0].events.push_back(ToClient::Response(1, 1));
    let (mut told, mut joins) = (0, 0);
    for _ in 0..200 {
        w.frame(0, false);
        told += usize::from(std::mem::take(&mut w.clients[0].told));
        while let Some(message) = w.clients[0].up.pop_front() {
            if let ToServer::Begin(sid) = message {
                joins += 1;
                w.clients[0].events.push_back(ToClient::Kick(sid));
            }
        }
    }
    assert_eq!((told, joins), (1, LIVE_SCRIPT_JOIN_TRIES));
    assert!(w.clients[0].ls.unsent_scripts().contains(&w.clients[0].script));
    // The next edit tries again.
    w.send_at(0, 0);
    w.settle().unwrap();
}
