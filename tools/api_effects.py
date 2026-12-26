#!/usr/bin/env python3
"""Which Roblox API has an effect in rustudio, read from the sources.

    python3 tools/api_effects.py             # rewrites the lists in docs/ENGINE-GAPS.md and
                                             # crates/rustudio-engine/src/api_effects.rs
    python3 tools/api_effects.py --check     # fails when those lists are out of date
    python3 tools/api_effects.py --why Class.Member   # the evidence for one member
"""
import bisect
import json
import multiprocessing
import os
import re
import sys

APP = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DUMP = os.path.join(APP, "api-dump.json")
TREES = ["engine", "player", "render", "physics", "core"]

# Sources that name members without acting on them.
SKIP_FILES = {
    "local_assets.rs", "theme.rs", "api.rs", "api_stubs.rs", "api_effects.rs", "stubs.rs", "telemetry.rs", "security.rs", "sim_access.rs",
}
SKIP_FNS = re.compile(
    r"^(event_exists|write_acts|setter_clamp\w*|content_twin|content_legacy_names|is_image_content_property"
    r"|push_mark_ex|mark_prop_classified|studio_default|constructor_default|non_visual_part_prop"
    r"|normalize_font_inner|stored_color_for|stored_cframe_for|roblox_cast_type|check_remote_listener)$"
)
SKIP_CONSTS = re.compile(r"EVENTS")

TOKEN = re.compile(
    r"""(?P<lc>//[^\n]*)|(?P<bc>/\*)|(?P<raw>\bb?c?r(?P<h>\#*)")|(?P<str>[bc]?")"""
    r"""|(?P<char>'(?:\\.[^']*|[^'\\])')|(?P<life>'\w+)|(?P<id>[A-Za-z_]\w*)|(?P<p>[^\s\w])|(?P<num>\d\w*)""",
    re.S,
)


def rust_tokens(src):
    """(kind, text, offset): identifiers, punctuation, string literals."""
    out, i, n = [], 0, len(src)
    while i < n:
        m = TOKEN.search(src, i)
        if not m:
            break
        i = m.end()
        k = m.lastgroup if m.lastgroup != "h" else "raw"
        if m.group("raw") is not None:
            close = '"' + m.group("h")
            e = src.find(close, i)
            e = n if e < 0 else e
            out.append(("s", src[i:e], m.start()))
            i = e + len(close)
        elif k == "str":
            j = i
            while j < n and src[j] != '"':
                j += 2 if src[j] == "\\" else 1
            out.append(("s", src[i:j], m.start()))
            i = j + 1
        elif k == "bc":
            depth = 1
            while depth and i < n:
                a, b = src.find("/*", i), src.find("*/", i)
                if b < 0:
                    i = n
                elif 0 <= a < b:
                    depth, i = depth + 1, a + 2
                else:
                    depth, i = depth - 1, b + 2
        elif k == "id":
            out.append(("i", m.group(), m.start()))
        elif k == "p":
            out.append(("p", m.group(), m.start()))
    return out


OPEN, CLOSE = "([{", ")]}"


def block_end(toks, i):
    """The index after the bracket group (or `;`) an item at `i` ends with."""
    depth = 0
    while i < len(toks):
        k, t, _ = toks[i]
        if k == "p":
            if t in OPEN:
                depth += 1
            elif t in CLOSE:
                depth -= 1
                if depth == 0 and t == "}":
                    return i + 1
            elif t == ";" and depth == 0:
                return i + 1
        i += 1
    return i


def block_ends(toks):
    """`block_end` of every `fn` in one pass: index → end."""
    out, open_fns, depth = {}, [], 0
    for i, (k, t, _) in enumerate(toks):
        if k == "i" and t == "fn":
            open_fns.append((i, depth))
        elif k == "p" and t in OPEN:
            depth += 1
        elif k == "p" and (t in CLOSE or t == ";"):
            depth -= t in CLOSE
            if t in "};":
                while open_fns and open_fns[-1][1] >= depth:
                    out[open_fns.pop()[0]] = i + 1
    return out


def is_test_attr(toks, i):
    """`#[test]`, `#[cfg(test)]`, `#[cfg(all(test, …))]` at `i`."""
    if toks[i][1] != "#" or i + 1 >= len(toks) or toks[i + 1][1] != "[":
        return False
    words, j, depth = [], i + 1, 0
    while j < len(toks):
        t = toks[j][1]
        if toks[j][0] == "p" and t == "[":
            depth += 1
        elif toks[j][0] == "p" and t == "]":
            depth -= 1
            if depth == 0:
                break
        elif toks[j][0] == "i":
            words.append(t)
        j += 1
    return words == ["test"] or (words[:1] == ["cfg"] and "test" in words and "not" not in words and "any" not in words)


def live_tokens(toks):
    """The tokens outside tests, declaration tables and capability lists."""
    out, i = [], 0
    while i < len(toks):
        k, t, _ = toks[i]
        if k == "p" and t == "#" and is_test_attr(toks, i):
            i = block_end(toks, item_start(toks, i))
            continue
        nxt = toks[i + 1][1] if i + 1 < len(toks) else ""
        if k == "i" and t == "fn" and SKIP_FNS.match(nxt):
            i = block_end(toks, i)
            continue
        if k == "i" and t in ("const", "static") and SKIP_CONSTS.search(nxt):
            i = block_end(toks, i)
            continue
        out.append(toks[i])
        i += 1
    return out


def item_start(toks, i):
    """Past the attributes at `i`."""
    while i + 1 < len(toks) and toks[i][1] == "#" and toks[i + 1][1] == "[":
        depth, i = 0, i + 1
        while i < len(toks):
            if toks[i][0] == "p" and toks[i][1] in OPEN:
                depth += 1
            elif toks[i][0] == "p" and toks[i][1] in CLOSE:
                depth -= 1
                if depth == 0:
                    break
            i += 1
        i += 1
    return i


NAME = re.compile(r"^[A-Za-z_]\w*$")
LUAU_WORD = re.compile(r"[.:]\s*([A-Za-z_]\w*)|[\"']([A-Za-z_]\w*)[\"'.]|(?:^|[{,;\n])\s*([A-Z]\w*)\s*=")
LUAU_ASSIGN = re.compile(r"\s*[-+*/]?=(?!=)")
LUAU_COMMENT = re.compile(r"--\[\[.*?\]\]|--[^\n]*", re.S)
# Calls that only store a value, or only name a signal.
WRITERS = {"with_property", "insert", "mark_prop", "store_prop", "set_prop", "store_prop_in_world", "remove", "store"}
# `format!("Button{n}{}")` / `"Button" .. n`: a name put together when it runs.
BUILT = re.compile(r"^\w*\{[^{}]*\}[\w{}]*$")
LUAU_BUILT = re.compile(r"\"([A-Za-z]\w{3,})\" *\.\. *[a-z(]")
WRAPPERS = {"format", "ustr", "ukey", "to_string", "into", "from", "Some"}


class Use:
    """One place a name is written in the sources."""

    __slots__ = ("file", "line", "fn", "how", "name")

    def __init__(self, file, line, fn, how):
        self.file, self.line, self.fn, self.how = file, line, fn, how

    def __repr__(self):
        return f"{self.file}:{self.line} {self.fn or '-'} [{self.how}]"


def luau_names(text):
    for m in LUAU_BUILT.finditer(text):
        yield f"^{m.group(1)}\\w*$", m.start(), "built"
    text = LUAU_COMMENT.sub(lambda m: re.sub(r"[^\n]", " ", m.group()), text)
    for m in LUAU_WORD.finditer(text):
        word = m.group(1) or m.group(2) or m.group(3)
        assigned = m.group(3) or (m.group(1) and LUAU_ASSIGN.match(text, m.end()))
        yield word, m.start(), "write" if assigned else "luau"


def scan_rust(rel, src, uses, near):
    toks = live_tokens(rust_tokens(src))
    line = line_index(src)
    ends = block_ends(toks)
    fns, calls = [], []  # (name, end index); the open brackets with their callee
    for i, (k, t, at) in enumerate(toks):
        while fns and i >= fns[-1][1]:
            fns.pop()
        if k == "i" and t == "fn" and i + 1 < len(toks) and toks[i + 1][0] == "i":
            fns.append((f"{toks[i + 1][1]}@{line(at)}", ends.get(i, len(toks))))
        elif k == "p" and t in OPEN:
            j = i - 1
            if j >= 0 and toks[j][1] == "!":
                j -= 1
            calls.append(toks[j][1] if t == "(" and j >= 0 and toks[j][0] == "i" else "")
        elif k == "p" and t in CLOSE and calls:
            calls.pop()
        elif k == "s":
            fn = fns[-1][0] if fns else ""
            callee = next((c for c in reversed(calls) if c not in WRAPPERS), "")
            if NAME.match(t):
                how = "fire" if "fire" in callee or callee in ("queue_event", "emit") else (
                    "signal" if callee in ("signal", "hears", "hears_event", "note_listener") else
                    "write" if callee in WRITERS else "name" if fn else "table")
                uses.setdefault(t, []).append(Use(rel, line(at), fn, how))
                near.setdefault((rel, fn), set()).add(t)
                near.setdefault((rel, ""), set()).add(t)
            elif BUILT.match(t) and callee not in WRITERS:
                pattern = re.sub(r"\\\{[^{}]*\\\}", r"\\w*", re.escape(t))
                if len(re.sub(r"\\w\*", "", pattern)) >= 5:
                    uses.setdefault("^" + pattern + "$", []).append(Use(rel, line(at), fn, "built"))
            elif "\n" in t or "." in t or ":" in t:
                for w, off, how in luau_names(t):
                    uses.setdefault(w, []).append(Use(rel, line(at + off), fn, how))
                    near.setdefault((rel, fn), set()).add(w)
                    near.setdefault((rel, ""), set()).add(w)


def line_index(src):
    ends = [m.start() for m in re.finditer("\n", src)]
    return lambda at: bisect.bisect_left(ends, at) + 1


def scan_luau(rel, src, uses, near):
    line = line_index(src)
    for w, off, how in luau_names(src):
        uses.setdefault(w, []).append(Use(rel, line(off), "", how))
        near.setdefault((rel, ""), set()).add(w)


def scan_file(rel):
    uses, near = {}, {}
    src = open(os.path.join(APP, "crates", rel), encoding="utf-8").read()
    (scan_rust if rel.endswith(".rs") else scan_luau)(rel, src, uses, near)
    return uses, near


def scan():
    """(name → uses, (file, fn) → the names written there)."""
    files = []
    for tree in TREES:
        for d, _, names in os.walk(os.path.join(APP, "crates", f"rustudio-{tree}", "src")):
            for f in names:
                rel = os.path.relpath(os.path.join(d, f), os.path.join(APP, "crates"))
                if f in SKIP_FILES or f.endswith("tests.rs") or "bench" in f or "selftest" in rel:
                    continue
                if f.endswith((".rs", ".luau")):
                    files.append((-os.path.getsize(os.path.join(d, f)), rel))
    uses, near = {}, {}
    with multiprocessing.Pool(min(4, os.cpu_count() or 1)) as pool:
        for u, n in pool.imap(scan_file, [rel for _, rel in sorted(files)]):
            for k, v in u.items():
                uses.setdefault(k, []).extend(v)
            near.update(n)
    return uses, near


# ------------------------------------------------------------- by hand
# What the scan cannot see. A member goes here with the reason, after reading
# the code; `--why Class.Member` shows what the scan found.

# Acts although the scan is not sure of it.
WORKS = [
    (r"Humanoid\.AutoJumpEnabled|(Starter)?Player\.(AutoJumpEnabled|CameraMode|Dev\w+|EnableMouseLockOption)",
     "read by Roblox's PlayerModule"),
    (r"(Dialog|DialogChoice)\.\w+", "read by Studio's MainBotChatScript2, which Play runs"),
    (r"ProximityPrompt\.(AutoLocalize|RootLocalizationTable)", "read by Studio's ProximityPrompt script, which Play runs"),
    (r"Audio(Chorus|Compressor|Distortion|Echo|Equalizer|Fader|Filter|Flanger|Gate|Limiter|PitchShifter|Reverb|"
     r"Tremolo)\.\w+|AudioTextToSpeech\.(Text|Speed|Pitch)|AudioDeviceOutput\.Player", "media.rs hands its table to the mixer"),
    (r"ParticleEmitter\.(Acceleration|Color|Drag|Enabled|Flipbook(BlendFrames|Framerate|Layout|Mode|StartRandom)|Lifetime|"
     r"LightEmission|Rate|RotSpeed|Shape|SpreadAngle|Squash)", "effects.rs emitter_cfg"),
    (r"ParticleEmitter2D\.(Acceleration|Color|Drag|Emission\w+|Flipbook\w+|Lifetime|LockedToParent|Rate|RotSpeed|Speed|"
     r"SpreadAngle|Squash|TextureContent)", "gui_fx.rs"),
    (r"BasePart\.(Back|Bottom|Front|Left|Right|Top)Surface", "scene.rs surfaces_of"),
    (r"StarterPlayer\.(Health|Name)DisplayDistance", "copied to the Player (mech.rs)"),
    (r"CylindricalConstraint\.RotationAxisVisible", "drawn by the editor (src/viewport.rs)"),
    (r"BillboardGui\.DistanceStep|InputObject\.Delta|PartOperation\.SmoothingAngle|GuiBase2d\.RootLocalizationTable|"
     r"BubbleChatMessageProperties\.\w+|Path2D\.ControlPointChanged|AnimationTrack\.DidLoop|GuiObject\.TouchRotate|"
     r"Mouse\.Move", "read by hand"),
]

# The name is in the sources, but nothing acts on it.
NOTHING = [
    (r"BallSocketConstraint\.Radius", "only written: drawing a Visible constraint has its own size"),
    (r"InputActionLabel\.\w+", "the class is not drawn"),
    (r"FollowTwistBoneBehavior\.\w+|FollowRotationBoneBehavior\.\w+", "the class is not simulated"),
]

# Has no effect here because it has none outside Roblox's own servers, app,
# hardware or Studio, or only tunes how Roblox runs: never reported.
ELSEWHERE = [
    (r"(\w*ImportData|ImportSession|RenderingTest|ReflectionMetadata\w*|\w*Patch\w*|Debugger\w*|ScriptDebugger|"
     r"Plugin\w*|Studio\w*|SyncScriptBuilder|TestService|FunctionalTest|LiveSyncService|LinkedInstanceService|"
     r"MicroProfilerService|AssetDeliveryProxy|AuroraScriptObject|TerrainDetail|ExecutedRemoteCommand|"
     r"RTAnimationTracker|TrackerLodController|NetworkSettings|RuntimeContentService|NetworkMarker|NetworkClient|"
     r"TaskScheduler|Feature\w*|AdPlacement|PlaceSettings|DataModelDiff|SceneAnalysisService|AssetPatchSettings|IncrementalPatchBuilder)\.\w+", "Studio's own tools"),
    (r"(AvatarCreationService|CaptureService|SocialService|NotificationService|PointsService|AdGui|ScreenshotHud|"
     r"ExperienceInviteOptions|\w*CoreGuiConfiguration|\w+ViewConfiguration|PlayerListConfiguration|RealtimeMedia|"
     r"UserGameSettings|VoiceChatService|TeleportOptions)\.\w+", "Roblox's app"),
    (r"DataModel\.\w+|TeleportService\.LocalPlayerArrivedFromTeleport|Players\.(BanningEnabled|PlayerMembershipChanged)|"
     r"Workspace\.AllowThirdPartySales|TextGenerator\.\w+", "Roblox's servers"),
    (r"VRService\.\w+|UserInputService\.(Device\w+Changed|UserCFrameChanged)|VideoDeviceInput\.\w+|"
     r"DragDetector\.VRSwitchKeyCode|AudioDeviceInput\.\w+|GuiButton\.\w+HapticEffect", "hardware rustudio does not drive"),
    (r"Workspace\.(ClientAnimatorThrottling|LuauTypeCheckMode|NextGenerationPhysicsSolver|PredictiveStreamingMode|"
     r"StreamingAdaptiveRadius)|Animator\.PreferLodEnabled|SoundService\.RespectFilteringEnabled|"
     r"AnimationNodeDefinition\.NodeId|AnimationValueNodeDefinition\.NodeId|StateMachineTransitionDefinition\.TransitionId",
     "only tunes how Roblox runs"),
    (r"CollectionService\.TagRemoved|HopperBin\.\w+|FloorWire\.\w+|Skin\.\w+|Humanoid\.Strafing|"
     r"VelocityMotor\.Hole", "nothing in Studio either"),
]
WORKS, NOTHING, ELSEWHERE = (
    [(re.compile(rf"^(?:{p})$"), why) for p, why in table] for table in (WORKS, NOTHING, ELSEWHERE)
)


def by_hand(table, key):
    return next((why for pattern, why in table if pattern.match(key)), None)

SKIP_TAGS = {"Deprecated", "Hidden", "NotScriptable"}
# Capabilities no game script has: a member that needs one is refused to it,
# whatever its Security says (crates/rustudio-engine/src/security.rs).
NOT_GAMES = {"PluginOrOpenCloud", "InternalTest"}


class Api:
    def __init__(self):
        self.dump = json.load(open(DUMP, encoding="utf-8"))
        self.parent = {c["Name"]: c["Superclass"] for c in self.dump["Classes"]}
        self.below, self.declared = {}, {}
        for c in self.dump["Classes"]:
            for a in self.above(c["Name"]):
                self.below.setdefault(a, set()).add(c["Name"])
            for m in c["Members"]:
                self.declared.setdefault((m["Name"], m["MemberType"]), set()).add(c["Name"])

    def above(self, c):
        while c in self.parent:
            yield c
            c = self.parent[c]

    def family(self, c):
        return (set(self.above(c)) - {"Instance", "Object"}) | self.below[c]

    def members(self):
        """What a game script may use: (class, member, kind, settable)."""
        for c in self.dump["Classes"]:
            for m in c["Members"]:
                sec = m["Security"]
                read, write = (sec, sec) if isinstance(sec, str) else (sec["Read"], sec["Write"])
                tags = {t for t in m.get("Tags") or [] if isinstance(t, str)}
                caps = m.get("Capabilities") or []
                to_read, to_write = (caps, caps) if isinstance(caps, list) else (caps.get("Read", []), caps.get("Write", []))
                if read != "None" or tags & SKIP_TAGS or NOT_GAMES & set(to_read):
                    continue
                settable = write == "None" and "ReadOnly" not in tags and not NOT_GAMES & set(to_write)
                yield c["Name"], m["Name"], m["MemberType"], settable


def twin(name):
    """A Content property and its older string twin are one value."""
    return name[: -len("Content")] if name.endswith("Content") else name + "Content"


def evidence(api, uses, near, cls, name, kind):
    """(verdict, the uses it rests on): works, unsure or nothing."""
    ignore = {"Property": {"write", "signal"}, "Event": {"signal", "write"}}.get(kind, set())
    names = [name] + ([twin(name)] if kind == "Property" else [])
    found = [u for n in names for u in uses.get(n, []) if u.how not in ignore]
    family = api.family(cls)
    ours = [u for u in found if near.get((u.file, u.fn), set()) & family]
    ours += [u for u in uses.get("^", []) if u.name.match(name) and near.get((u.file, ""), set()) & family]
    ours += [u for u in uses.get("^", []) if len(api.declared[name, kind]) == 1 and u.name.pattern[1].isupper() and u.name.match(name)]
    ours = ours or [u for u in found if near.get((u.file, ""), set()) & family]
    # (A name only listed in a table outside every function may be a
    # declaration: those are read by hand.)
    # (A METHODS table is what makes a function implemented.)
    solid = [u for u in ours if u.how != "table" or kind == "Function"]
    if solid:
        return "works", solid
    if len(api.declared[name, kind]) == 1 and any(u.how != "table" for u in found):
        return "works", found
    return ("unsure" if found else "nothing"), found


def inventory():
    api = Api()
    uses, near = scan()
    built = []
    for k in [k for k in uses if k.startswith("^")]:
        for u in uses.pop(k):
            u.name = re.compile(k)
            built.append(u)
    uses["^"] = built
    rows = []
    for cls, name, kind, settable in api.members():
        key = f"{cls}.{name}"
        verdict, found = evidence(api, uses, near, cls, name, kind)
        why = ""
        if reason := by_hand(NOTHING, key):
            verdict, why = "nothing", reason
        elif verdict != "works" and (reason := by_hand(WORKS, key)):
            verdict, why = "works", reason
        if verdict != "works" and (reason := by_hand(ELSEWHERE, key)):
            verdict, why = "elsewhere", reason
        rows.append((cls, name, kind, settable, verdict, why, found))
    return rows


# ----------------------------------------------------------- the report
# What games use most, first: an ESTIMATE from common Roblox code (the corpus
# docs/ENGINE-GAPS.md measured never met these, or they would be closed).
# A member leaves the report's top as soon as it has an effect.
COMMON = """
Player.RespawnLocation Tool.ToolTip ClickDetector.CursorIcon GuiService.AutoSelectGuiEnabled
GuiService.GuiNavigationEnabled Humanoid.NameOcclusion ProximityPromptService.MaxPromptsVisible
Workspace.FallHeightEnabled ScrollingFrame.ElasticBehavior GuiObject.SelectionOrder StarterPlayer.UserEmotesEnabled
CharacterMesh.OverlayTextureId CharacterMesh.BaseTextureId VehicleSeat.HeadsUpDisplay TextLabel.TextDirection
DragDetector.RunLocally BoxHandleAdornment.Shading ColorCorrectionEffect.ColorLutContent UIGradient.TileMode
AnalyticsService.LogProgressionStartEvent AnalyticsService.LogProgressionCompleteEvent Decal.UVOffset Decal.UVScale
LayerCollector.InputSinkEnabled UIDragDetector.CursorIcon DragDetector.ActivatedCursorIcon Model.LevelOfDetail
AudioEmitter.OcclusionEnabled AudioEmitter.ReverbEnabled ParticleEmitter.WarpEnabled ParticleEmitter.DetailEnabled
TextBox.ShowNativeInput StarterPlayer.ClassicDeath BasePart.AudioCanCollide InputBinding.PressedThreshold
WrapLayer.BindOffset SurfaceGui.ToolPunchThroughDistance Player.EmotesLoaded SoundService.OcclusionEnabled
""".split()

DOCS = os.path.join(APP, "docs", "ENGINE-GAPS.md")
BEGIN, END = "<!-- api_effects.py: begin -->", "<!-- api_effects.py: end -->"
TABLE = os.path.join(APP, "crates", "rustudio-engine", "src", "api_effects.rs")


def by_class(rows):
    out = {}
    for r in rows:
        out.setdefault(r[0], []).append(r[1])
    return "; ".join(f"**{c}** {', '.join(m)}" for c, m in sorted(out.items()))


def is_said(r):
    """A member the Output reports: an event nothing fires, a property a
    script can set that nothing reads (stub functions report themselves)."""
    return r[4] == "nothing" and (r[2] == "Event" or (r[2] == "Property" and r[3]))


def report(rows):
    kinds = [("Properties a script can set", lambda r: r[2] == "Property" and r[3]),
             ("Read-only properties", lambda r: r[2] == "Property" and not r[3]),
             ("Events", lambda r: r[2] == "Event"), ("Functions", lambda r: r[2] == "Function"),
             ("Callbacks", lambda r: r[2] == "Callback")]
    out = ["| | Has an effect | None | None, and none expected | Unsure |", "|---|---|---|---|---|"]
    for label, pick in kinds:
        n = {}
        for r in filter(pick, rows):
            n[r[4]] = n.get(r[4], 0) + 1
        out.append("| " + " | ".join([label] + [str(n.get(v, 0)) for v in ("works", "nothing", "elsewhere", "unsure")]) + " |")
    dead = {f"{r[0]}.{r[1]}" for r in rows if r[4] == "nothing" and (r[2] != "Property" or r[3])}
    top = [k for k in COMMON if k in dead][:20]
    out += ["", "The twenty without effect that games use most (order: an estimate):", ""]
    out += [f"{i}. {k}" for i, k in enumerate(top, 1)]
    for title, kind in (("Events nothing fires", "Event"), ("Properties nothing reads", "Property")):
        out += ["", f"{title}: " + by_class([r for r in rows if is_said(r) and r[2] == kind]) + "."]
    out += ["", "Stub functions (each says so on its first call): "
            + by_class([r for r in rows if r[4] == "nothing" and r[2] == "Function"]) + "."]
    out += ["", "None expected, never reported:", ""]
    for why in dict.fromkeys(why for _, why in ELSEWHERE):
        mine = [r for r in rows if r[4] == "elsewhere" and r[5] == why]
        out.append(f"- {why}: {len(mine)} members of {', '.join(sorted({r[0] for r in mine}))}.")
    out += ["", "Unsure (the name is used, but for another class; never reported): "
            + by_class([r for r in rows if r[4] == "unsure" and r[2] != "Function"]) + "."]
    return "\n".join(out)


def docs(rows):
    """docs/ENGINE-GAPS.md as it is, and with the lists of these rows."""
    text = open(DOCS, encoding="utf-8").read()
    head, rest = text.split(BEGIN)
    _, tail = rest.split(END)
    return text, f"{head}{BEGIN}\n{report(rows)}\n{END}{tail}"


def table(rows):
    """api_effects.rs: what the Output reports (stubs.rs), one member a line."""
    lines = [f'    ("{r[0]}", "{r[1]}", {"true" if r[2] == "Event" else "false"}),' for r in sorted(rows) if is_said(r)]
    return "\n".join([
        "//! Generated by tools/api_effects.py: run it again after giving one of these an",
        "//! effect; don't edit by hand.",
        "",
        "/// The properties and events that do nothing here, by the class that declares",
        "/// them; true for an event.",
        "#[rustfmt::skip]",
        "pub static WITHOUT_EFFECT: &[(&str, &str, bool)] = &[", *lines, "];", ""])


def main():
    rows = inventory()
    if "--why" in sys.argv:
        for r in rows:
            if f"{r[0]}.{r[1]}" in sys.argv[2:]:
                print(f"{r[0]}.{r[1]}: {r[4]} {r[5]}")
                for u in r[6][:20]:
                    print("   ", u)
        return
    old, new = docs(rows)
    if "--check" in sys.argv:
        if old != new or open(TABLE, encoding="utf-8").read() != table(rows):
            sys.exit("docs/ENGINE-GAPS.md or api_effects.rs is out of date: run python3 tools/api_effects.py")
        return
    open(DOCS, "w", encoding="utf-8").write(new)
    open(TABLE, "w", encoding="utf-8").write(table(rows))
    print(f"{sum(map(is_said, rows))} properties and events without effect; wrote {DOCS} and {TABLE}")


if __name__ == "__main__":
    main()
