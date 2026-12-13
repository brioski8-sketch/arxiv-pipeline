#!/bin/bash
# Cron wrapper: update arxiv DB -> generate report.
#
# The influential (most-cited) channel is NOT here: it runs on its own Tuesday
# job (run_arxiv_influential.sh) so it gets a clean arXiv request budget.
#
# HARD BUDGET: cron.script_timeout_seconds = 1200 in config.yaml. The whole
# wrapper must finish inside that, so every step is individually bounded and a
# slow/throttled step can NEVER take the report down with it. `timeout` exits
# 124 when it fires — reported below rather than silently swallowed.
#
# The PULL no longer runs here. It is a daily shard (run_arxiv_pull.sh, 7
# queries/run over a 4-day cycle) so it never burns the whole arXiv budget in
# one morning. This job summarises the last 7 pull logs and writes the report.
#
# `python3 -u` everywhere: Python block-buffers stdout when redirected, so the
# logs used to sit at 0 bytes during a hang and the failure looked silent.
#
# All arXiv/OpenAlex requests identify via mailto (see ARXIV_MAILTO / the
# MAILTO constants in each script). Override with ARXIV_MAILTO=you@example.com.
cd "$HOME/.hermes/datasets/arxiv"

LOG_DIR="$HOME/.hermes/logs/arxiv"
mkdir -p "$LOG_DIR"
DAY=$(date +%F)
REPORT_LOG="$LOG_DIR/report_$DAY.log"

# Step 1: the pull is a DAILY shard now (run_arxiv_pull.sh): 7 of 28 queries per run,
#         one full cycle every 4 days, and the cursor advances even when a query fails.
#         So a failed shard is RE-QUEUED and pulled again next cycle — it is not a hole
#         in the collection. Judge the NEWEST run; only escalate when the cycle itself is
#         broken (daily job stopped, or failures repeating). Summing `failed=` across the
#         window was wrong: one bad 403 day poisoned the banner for a week after recovery.
RECENT_PULLS=$(ls -1 "$LOG_DIR"/pull_*.log 2>/dev/null | sort | tail -7)
PULL_RUNS=0
PULL_NEW=0
if [ -n "$RECENT_PULLS" ]; then
    PULL_RUNS=$(grep -ah "ARXIV_PULL_RESULT:" $RECENT_PULLS 2>/dev/null | wc -l | tr -d ' ')
    PULL_NEW=$(grep -ah "ARXIV_PULL_RESULT:" $RECENT_PULLS 2>/dev/null \
        | sed -n 's/.*new=\([0-9][0-9]*\).*/\1/p' | awk '{s+=$1} END {print s+0}')
fi

NEWEST_PULL=$(ls -1t "$LOG_DIR"/pull_*.log 2>/dev/null | head -1)
NEWEST_RESULT=""
NEWEST_NEW=0
NEWEST_FAILED=0
NEWEST_SHARD="?"
NEWEST_QUERIES="?"
if [ -n "$NEWEST_PULL" ]; then
    NEWEST_RESULT=$(grep -ah "ARXIV_PULL_RESULT:" "$NEWEST_PULL" 2>/dev/null | tail -1)
fi
if [ -n "$NEWEST_RESULT" ]; then
    NEWEST_NEW=$(printf '%s' "$NEWEST_RESULT" | sed -n 's/.*new=\([0-9][0-9]*\).*/\1/p')
    NEWEST_FAILED=$(printf '%s' "$NEWEST_RESULT" | sed -n 's/.*failed=\([0-9][0-9]*\).*/\1/p')
    NEWEST_SHARD=$(printf '%s' "$NEWEST_RESULT" | sed -n 's/.*shard=\([0-9]*\/[0-9]*\).*/\1/p')
    NEWEST_QUERIES=$(printf '%s' "$NEWEST_RESULT" | sed -n 's/.*queries_run=\([0-9][0-9]*\).*/\1/p')
fi
[ -n "$NEWEST_SHARD" ] || NEWEST_SHARD="?"
[ -n "$NEWEST_QUERIES" ] || NEWEST_QUERIES="?"

PULL_AGE_DAYS=99
if [ -n "$NEWEST_PULL" ]; then
    PULL_AGE_DAYS=$(( ( $(date +%s) - $(date -r "$NEWEST_PULL" +%s) ) / 86400 ))
fi

# Consecutive most-recent runs that failed. ONE failure is a retry, not a hole.
CONSEC_FAILED=0
while read -r _log; do
    [ -n "$_log" ] || continue
    _failed=$(grep -ah "ARXIV_PULL_RESULT:" "$_log" 2>/dev/null | tail -1 \
        | sed -n 's/.*failed=\([0-9][0-9]*\).*/\1/p')
    [ -n "$_failed" ] || _failed=1        # no result line == the run did not complete
    [ "$_failed" -gt 0 ] || break
    CONSEC_FAILED=$((CONSEC_FAILED + 1))
done < <(ls -1t "$LOG_DIR"/pull_*.log 2>/dev/null)

# The cycle is broken only when the daily job stopped or failures are repeating.
CYCLE_BROKEN=0
CYCLE_REASON=""
if [ -z "$NEWEST_PULL" ]; then
    CYCLE_BROKEN=1
    CYCLE_REASON="no pull log at all"
elif [ "$PULL_AGE_DAYS" -gt 2 ]; then
    CYCLE_BROKEN=1
    CYCLE_REASON="newest pull log is ${PULL_AGE_DAYS} days old (expected <=1)"
elif [ "$CONSEC_FAILED" -ge 2 ]; then
    CYCLE_BROKEN=1
    CYCLE_REASON="${CONSEC_FAILED} consecutive pull runs failed"
fi

# arXiv ToU: "no more than one request every three seconds" applies across ALL
# of this client's requests. The influential channel now runs on its own day,
# so the pull hands straight off to the report (OpenAlex, not arXiv).

# Step 1b (influential/most-cited) is NOT here any more. arXiv's limit is
# per-IP and collective: starting it 5 s after this pull guaranteed 429s, so it
# never finished and re-did the same queries weekly. It now runs on its own
# Tuesday job (run_arxiv_influential.sh) with a clean budget.

# Step 2: Generate the scored report — runs even if 1/1b were killed above.
timeout 360 python3 -u generate_report.py > "$REPORT_LOG" 2>&1
REPORT_STATUS=$?

# Step 3: Read the short report and combine with summary
SHORT_REPORT=$(cat "$HOME/.hermes/datasets/arxiv/reports/short_$(date +%Y-%m-%d).txt" 2>/dev/null)

status_note() {
    # 124 = `timeout` killed it; 0 = clean; anything else = real error.
    case "$1" in
        0)   echo "ok" ;;
        124) echo "TIMED OUT (step budget exceeded)" ;;
        *)   echo "FAILED rc=$1" ;;
    esac
}

# Parse the machine-readable result update_arxiv.py prints as its last line.
# A genuinely quiet week (failed=0) and a dead pull (failed>0) used to be
# indistinguishable, which is how the 2026-09-28 total collection failure
# reached the user as silence instead of an alert.

echo "=== Arxiv Pipeline Run: $(date) ==="
echo "Pull:        newest run shard ${NEWEST_SHARD} (${PULL_AGE_DAYS}d old) -- new=${NEWEST_NEW} failed=${NEWEST_FAILED}"
echo "             last ${PULL_RUNS} runs: new=${PULL_NEW} papers"
echo "Influential: moved to its own Tuesday job (clean arXiv budget)"
echo "Report:      $(status_note "$REPORT_STATUS") -- $(tail -1 "$REPORT_LOG" 2>/dev/null)"
echo ""
if [ "$CYCLE_BROKEN" -eq 1 ]; then
    echo "*** COLLECTION FAILURE — DO NOT REPORT THIS AS A QUIET WEEK ***"
    echo "Cause: $CYCLE_REASON."
    echo "Newest run: shard ${NEWEST_SHARD}, new=${NEWEST_NEW}, failed=${NEWEST_FAILED}."
    echo "Consecutive failed runs at the top of the window: ${CONSEC_FAILED} of ${PULL_RUNS}."
    echo "A single failed shard is NOT a collection failure: the pull advances one shard per day"
    echo "over a 4-day cycle, so a failed shard's queries are re-queued and retried next cycle."
    echo "This banner means the cycle itself is broken — the daily job stopped, or the same"
    echo "shard has failed repeatedly. Any 'no new papers' message below is an artefact of that."
    if [ -n "$NEWEST_PULL" ] && [ "$NEWEST_FAILED" -gt 0 ]; then
        echo "Errors in the newest pull log:"
        grep -ah -E "ERROR fetching|ABORT:|gave up after" "$NEWEST_PULL" 2>/dev/null | tail -10
    fi
    echo "Last lines of the newest pull log:"
    tail -10 "$NEWEST_PULL" 2>/dev/null
    echo "*** END COLLECTION FAILURE ***"
    echo ""
elif [ "$NEWEST_FAILED" -gt 0 ]; then
    echo "*** SHARD RETRY PENDING — coverage intact, not a collection failure ***"
    echo "Shard ${NEWEST_SHARD} failed ${NEWEST_FAILED} of ${NEWEST_QUERIES} queries today."
    echo "The cursor advances on failure, so those queries are pulled again next cycle"
    echo "(within 4 days). Weekly total from the last ${PULL_RUNS} runs: ${PULL_NEW} new papers."
    echo "Escalates to a real failure if the same shard fails again next cycle."
    grep -ah -E "ERROR fetching|ABORT:" "$NEWEST_PULL" 2>/dev/null | tail -5
    echo "*** END SHARD RETRY PENDING ***"
    echo ""
fi
if [ -z "$SHORT_REPORT" ]; then
    # Plan B (2026-12-12): this used to warn and still exit 0, so a report that was
    # never written counted as a clean run. A quiet week still writes the file; an
    # absent file means generate_report.py failed to produce it.
    echo "WARNING: no short report for $(date +%F) — generate_report.py did not write one."
    echo "Last 15 lines of the report log:"
    tail -15 "$REPORT_LOG" 2>/dev/null
    OUTPUT_RC=4
fi
echo "${SHORT_REPORT}"
echo ""
echo "Full report: $HOME/.hermes/datasets/arxiv/reports/arxiv_briefing_$(date +%Y-%m-%d).md"
exit "${OUTPUT_RC:-0}"
