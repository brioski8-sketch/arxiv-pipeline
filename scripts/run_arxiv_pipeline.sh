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
PULL_LOG="$LOG_DIR/pull_$DAY.log"
REPORT_LOG="$LOG_DIR/report_$DAY.log"

# Step 1: the pull is a DAILY shard now (run_arxiv_pull.sh). Summarise the last
#         seven pull logs here instead of hitting arXiv from the report job.
RECENT_PULLS=$(ls -1 "$LOG_DIR"/pull_*.log 2>/dev/null | sort | tail -7)
PULL_RUNS=0
PULL_NEW=0
PULL_FAILED=0
if [ -n "$RECENT_PULLS" ]; then
    PULL_RUNS=$(grep -ah "ARXIV_PULL_RESULT:" $RECENT_PULLS 2>/dev/null | wc -l | tr -d ' ')
    PULL_NEW=$(grep -ah "ARXIV_PULL_RESULT:" $RECENT_PULLS 2>/dev/null \
        | sed -n 's/.*new=\([0-9][0-9]*\).*/\1/p' | awk '{s+=$1} END {print s+0}')
    PULL_FAILED=$(grep -ah "ARXIV_PULL_RESULT:" $RECENT_PULLS 2>/dev/null \
        | sed -n 's/.*failed=\([0-9][0-9]*\).*/\1/p' | awk '{s+=$1} END {print s+0}')
fi
PULL_STATUS=0
NEWEST_PULL=$(ls -1t "$LOG_DIR"/pull_*.log 2>/dev/null | head -1)
PULL_AGE_DAYS=99
if [ -n "$NEWEST_PULL" ]; then
    PULL_AGE_DAYS=$(( ( $(date +%s) - $(date -r "$NEWEST_PULL" +%s) ) / 86400 ))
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
echo "Pull:        $PULL_RUNS shard runs in the last 7 logs, newest ${PULL_AGE_DAYS}d old -- new=$PULL_NEW failed=$PULL_FAILED"
echo "Influential: moved to its own Tuesday job (clean arXiv budget)"
echo "Report:      $(status_note "$REPORT_STATUS") -- $(tail -1 "$REPORT_LOG" 2>/dev/null)"
echo ""
if [ "$PULL_FAILED" -gt 0 ] || [ "$PULL_AGE_DAYS" -gt 3 ]; then
    echo "*** COLLECTION FAILURE — DO NOT REPORT THIS AS A QUIET WEEK ***"
    if [ "$PULL_FAILED" -gt 0 ]; then
        echo "The newest pull shard is ${PULL_AGE_DAYS} days old (expected <=1) and"
        echo "$PULL_FAILED queries failed across $PULL_RUNS runs. Any 'no new papers' message below"
        echo "is an artefact of the failure, not a real result."
        echo "Recent pull errors:"
        grep -ah -E "ERROR fetching|ABORT:|gave up after" $RECENT_PULLS 2>/dev/null | tail -20
    else
        echo "The pull script exited rc=${PULL_STATUS} (124 = hard timeout) without a"
        echo "completion summary, so the pull did not finish. Treat any 'no new papers'"
        echo "message below as an artefact of the failure, not a real result."
        echo "Last lines of the pull log:"
        tail -20 "$PULL_LOG" 2>/dev/null
    fi
    echo "*** END COLLECTION FAILURE ***"
    echo ""
fi
if [ -z "$SHORT_REPORT" ]; then
    echo "WARNING: no short report for $(date +%F) — generate_report.py did not write one."
    echo "Last 15 lines of the report log:"
    tail -15 "$REPORT_LOG" 2>/dev/null
fi
echo "${SHORT_REPORT}"
echo ""
echo "Full report: $HOME/.hermes/datasets/arxiv/reports/arxiv_briefing_$(date +%Y-%m-%d).md"
exit 0
