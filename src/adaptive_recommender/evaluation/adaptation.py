"""Time-to-Adapt evaluation module for session-aware recommender (W3-06).

Measures how many interactions within a session are required after a user
shifts their interest to a new category before an item from that category
appears in the Top-K recommendations.

Adheres strictly to the frozen Week 3 protocol:
- If a target category has no items in the retrieved candidate pool, the case
  is marked 'unreachable' rather than penalizing adaptation speed.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterable, Mapping, Sequence
from typing import Any


def compute_time_to_adapt(
    session_events: Iterable[Mapping[str, Any]],
    candidate_pools: Mapping[str, Sequence[Mapping[str, Any]]],
    k: int = 10,
) -> dict[str, Any]:
    """Compute Time-to-Adapt metric on sequential session events.

    Args:
        session_events: Sequence of session events sorted chronologically.
            Each event dict requires: user_id, user_session, category_code, event_time, adaptive_top_k.
        candidate_pools: Map of user_id -> list of candidate dicts with 'product_id' and 'category_code'.
        k: Top-K recommendation cut-off.

    Returns:
        Structured dictionary of adaptation metrics, reachable vs unreachable counts,
        and latency distribution.
    """
    # Group events by (user_id, user_session)
    sessions: dict[tuple[str, str], list[Mapping[str, Any]]] = {}
    for event in session_events:
        user_id = str(event.get("user_id", ""))
        session_id = str(event.get("user_session", ""))
        cat = event.get("category_code")
        if not user_id or not session_id or not cat:
            continue
        sessions.setdefault((user_id, session_id), []).append(event)

    total_sessions = len(sessions)
    shift_sessions = 0
    reachable_shifts = 0
    unreachable_shifts = 0
    steps_to_adapt_list: list[int] = []
    adaptation_step_histogram: Counter[int] = Counter()
    never_adapted_reachable = 0

    for (user_id, session_id), events in sessions.items():
        if len(events) < 2:
            continue

        # Detect category shifts within session
        initial_cat = events[0].get("category_code")
        shift_event_idx = None
        target_new_cat = None

        for idx, ev in enumerate(events[1:], start=1):
            cur_cat = ev.get("category_code")
            if cur_cat and cur_cat != initial_cat:
                shift_event_idx = idx
                target_new_cat = cur_cat
                break

        if shift_event_idx is None or target_new_cat is None:
            continue

        shift_sessions += 1

        # Check candidate reachability
        user_candidates = candidate_pools.get(user_id, [])
        candidate_categories = {c.get("category_code") for c in user_candidates if c.get("category_code")}

        if target_new_cat not in candidate_categories:
            unreachable_shifts += 1
            continue

        reachable_shifts += 1

        # Measure steps after shift until target_new_cat appears in Top-K
        adapted = False
        steps_taken = 0
        for ev in events[shift_event_idx:]:
            steps_taken += 1
            top_k_cats = ev.get("adaptive_top_k_categories") or []
            if target_new_cat in top_k_cats[:k]:
                adapted = True
                steps_to_adapt_list.append(steps_taken)
                adaptation_step_histogram[steps_taken] += 1
                break

        if not adapted:
            never_adapted_reachable += 1

    mean_steps = (
        sum(steps_to_adapt_list) / len(steps_to_adapt_list)
        if steps_to_adapt_list
        else 0.0
    )

    return {
        "k": k,
        "total_sessions_analyzed": total_sessions,
        "category_shift_sessions": shift_sessions,
        "unreachable_shifts_due_to_candidate_ceiling": unreachable_shifts,
        "reachable_shifts": reachable_shifts,
        "successfully_adapted_sessions": len(steps_to_adapt_list),
        "never_adapted_reachable_sessions": never_adapted_reachable,
        "mean_steps_to_adapt": round(mean_steps, 2),
        "adaptation_step_distribution": dict(sorted(adaptation_step_histogram.items())),
        "adapted_in_1_step_pct": round(
            (adaptation_step_histogram.get(1, 0) / reachable_shifts * 100.0)
            if reachable_shifts
            else 0.0,
            2,
        ),
        "adapted_within_2_steps_pct": round(
            ((adaptation_step_histogram.get(1, 0) + adaptation_step_histogram.get(2, 0))
             / reachable_shifts * 100.0)
            if reachable_shifts
            else 0.0,
            2,
        ),
    }
