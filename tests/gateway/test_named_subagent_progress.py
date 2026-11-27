"""Per-tool child activity must reach its origin even after the parent yields."""
import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from gateway.config import Platform
from gateway.run_turn_progress import GatewayTurnProgressMixin
from gateway.turn_context import TurnContext


class Harness(GatewayTurnProgressMixin):
    def __init__(self, *, active=True, enabled=True):
        self.pending = []
        self._runner = SimpleNamespace(
            _deliver_platform_notice=AsyncMock(),
            _delivery_adapter_for=lambda source: SimpleNamespace(
                supports_code_blocks=True, format_tool_preview=lambda preview: preview.text,
            ),
        )
        self._ctx = TurnContext(
            source=SimpleNamespace(platform=Platform.TELEGRAM, chat_id="123", thread_id="709"),
            tool_progress_enabled=enabled, progress_mode="all",
            _run_still_current=lambda: active,
        )

    def _schedule(self, coro, **kwargs):
        self.pending.append(asyncio.create_task(coro))

    async def flush(self):
        await asyncio.gather(*self.pending)

    def emit(self, agent="sa-1", goal="[Bima · Backend] Fix parser", number=1, **extra):
        data = dict(subagent_id=agent, goal=goal, tool_count=number,
                    tool_name="terminal", args={"command": "printf test"}, preview="printf test")
        data.update(extra)
        self.progress_callback("subagent.tool", **data)


@pytest.mark.asyncio
@pytest.mark.parametrize("active", [True, False])
async def test_each_tool_reaches_original_thread_even_after_parent_yields(active):
    h = Harness(active=active)
    h.emit(number=1)
    h.emit(agent="sa-2", goal="[Nara · QA] Test parser", number=1)
    h.emit(number=2)
    await h.flush()
    calls = h._runner._deliver_platform_notice.call_args_list
    assert len(calls) == 3
    assert all(c.args[0] is h._ctx.source for c in calls)
    assert "Bima · Backend" in calls[0].args[1]
    assert "Nara · QA" in calls[1].args[1]
    assert "sa-1" not in calls[2].args[1] and "#2" not in calls[2].args[1]
    assert all("terminal" in c.args[1] for c in calls)


@pytest.mark.asyncio
async def test_secrets_are_redacted_before_preview_truncation():
    h = Harness()
    secret = "sk-" + "a" * 48
    h.emit(args={"command": f"curl -H 'Authorization: Bearer {secret}' localhost"}, preview=secret)
    await h.flush()
    text = h._runner._deliver_platform_notice.call_args.args[1]
    assert secret not in text
    assert "```\n" in text and text.endswith("```")
    assert "terminal" in text
    from agent.display import get_tool_emoji
    assert get_tool_emoji("terminal", default="⚙️") in text


@pytest.mark.asyncio
async def test_native_renderer_parity_and_parent_state_isolation():
    from copy import copy
    from dataclasses import replace
    from queue import Queue
    from tools.delegation_redaction import redact_child_value, redact_child_text

    cases = [
        ("terminal", {"command": "git status --short\npython3 test_xyz_cluster.py"}, "command preview"),
        ("read_file", {"path": "AGENTS.md"}, "AGENTS.md"),
        ("skill_view", {"name": "hermes-agent"}, "hermes-agent"),
        ("vision_analyze", {"image_url": "image.png", "question": "Check layout"}, "Check layout"),
    ]
    for mode in ["all", "new", "verbose"]:
        for tool, args, preview in cases:
            h = Harness(active=False)
            h._ctx.progress_mode = mode
            parent_queue = Queue()
            h._ctx.progress_queue = parent_queue
            h._ctx.last_was_terminal_block[0] = True
            h._ctx._cleanup_progress = True
            h._ctx._cleanup_msg_ids = ["parent-message"]
            oracle = copy(h)
            oracle._ctx = replace(h._ctx, progress_queue=Queue(), last_was_terminal_block=[False])
            expected = oracle._progress_build_message(tool, redact_child_text(preview, force=True), redact_child_value(args, force=True))
            if expected is None:
                expected = oracle._ctx.progress_queue.get_nowait()
            h.emit(tool_name=tool, args=args, preview=preview)
            await h.flush()
            text = h._runner._deliver_platform_notice.call_args.args[1]
            assert text == "[Bima · Backend] " + expected
            assert parent_queue.empty()
            assert h._ctx.last_was_terminal_block == [True]
            assert h._ctx._cleanup_msg_ids == ["parent-message"]


@pytest.mark.asyncio
async def test_disabled_or_interrupted_feed_does_not_send():
    for enabled, interrupted in [(False, False), (True, True)]:
        h = Harness(enabled=enabled)
        h._ctx.agent_holder = [SimpleNamespace(is_interrupted=interrupted)]
        h.emit()
        await h.flush()
        h._runner._deliver_platform_notice.assert_not_called()


@pytest.mark.asyncio
async def test_interruption_after_enqueue_suppresses_queued_sends():
    h = Harness()
    h.emit()
    h._ctx.agent_holder = [SimpleNamespace(is_interrupted=True)]
    await h.flush()
    h._runner._deliver_platform_notice.assert_not_called()


@pytest.mark.asyncio
async def test_thinking_and_private_text_are_never_forwarded():
    h = Harness()
    for event in ["subagent.thinking", "subagent.text"]:
        h.progress_callback(event, subagent_id="sa-1", text="PRIVATE REASONING")
    h.emit(tool_name="_thinking", preview="PRIVATE REASONING")
    await h.flush()
    h._runner._deliver_platform_notice.assert_not_called()


@pytest.mark.asyncio
async def test_unnamed_child_has_unambiguous_identity():
    h = Harness()
    h.emit(goal="Check parser")
    await h.flush()
    text = h._runner._deliver_platform_notice.call_args.args[1]
    assert "Agent 1" in text and "Check parser" not in text and "sa-1" not in text


@pytest.mark.asyncio
async def test_cancelled_child_does_not_hide_other_child_tools():
    h = Harness()
    h.emit(agent="sa-1")
    h.progress_callback("subagent.complete", subagent_id="sa-1", status="cancelled")
    h.emit(agent="sa-2", goal="[Nara · QA] Check")
    await h.flush()
    calls = h._runner._deliver_platform_notice.call_args_list
    assert len(calls) == 1
    assert "Nara · QA" in calls[0].args[1]


@pytest.mark.asyncio
async def test_sends_are_serialized_and_preview_is_bounded():
    h = Harness()
    entered = asyncio.Event()
    release = asyncio.Event()
    messages = []

    async def send(source, text):
        messages.append(text)
        if len(messages) == 1:
            entered.set()
            await release.wait()

    h._runner._deliver_platform_notice = send
    h.emit(number=1, args={"command": "x" * 10000})
    h.emit(number=2)
    await entered.wait()
    assert len(messages) == 1
    release.set()
    await h.flush()
    assert len(messages) == 2
    assert all(len(m) < 3500 for m in messages)


@pytest.mark.asyncio
async def test_real_child_relay_preserves_all_tools_across_batch_boundary():
    from tools.delegate_tool_progress import _build_child_progress_callback

    h = Harness(active=False)
    parent = SimpleNamespace(tool_progress_callback=h.progress_callback)
    relay = _build_child_progress_callback(
        0, "[Bima · Integration] Check relay", parent,
        subagent_id="sa-integration", parent_id="parent-test", depth=1,
    )
    for index in range(7):
        relay("tool.started", "terminal", "short preview", {"command": f"printf actual-{index}"})
    await h.flush()
    messages = [c.args[1] for c in h._runner._deliver_platform_notice.call_args_list]
    assert len(messages) == 7
    assert all(f"actual-{index}" in message for index, message in enumerate(messages))
    assert "#7" not in messages[-1] and "Bima · Integration" in messages[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("quiet", ["off", "log", "heartbeat", "other-platform"])
async def test_silent_work_and_other_platforms_remain_silent(quiet):
    h = Harness()
    if quiet in {"off", "log"}:
        h._ctx.progress_mode = quiet
    elif quiet == "heartbeat":
        h._ctx.scheduled_heartbeat = True
    else:
        h._ctx.source.platform = Platform.SLACK
    h.emit()
    await h.flush()
    h._runner._deliver_platform_notice.assert_not_called()
