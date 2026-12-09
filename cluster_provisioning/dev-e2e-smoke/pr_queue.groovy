// Shared code for smoke-test PR gating. Loaded with `load` by:
//   - Jenkinsfile               (dev-e2e-smoke: commit statuses, Claim Commit, pinned ref)
//   - Jenkinsfile.pr-poller     (dispatcher: picks the next SHA to test)
//   - Jenkinsfile.queue-refresh (posts "Queued — N ahead" statuses, publishes the queue page)
//
// The poller and the refresh job both call compute(), so the queue order published on the
// queue page is the order the dispatcher actually uses.
//
// GitHub commit statuses (context CONTEXT) are the only state store:
//   pending "Queued — N ahead"  waiting (posted only by the refresh job)
//   pending "Running"           in progress (posted only by dev-e2e-smoke)
//   success/failure/error       final result
//
// Every GitHub call must run inside withGitHub { ... }, which binds the token as $GH_TOKEN.
// Times are ISO-8601 UTC strings ("2026-12-09T10:00:00Z"), which compare correctly as strings.
// All time values come from `date` on the agent, so no java.time script approvals are needed.
//
// Requires the Pipeline Utility Steps plugin (readJSON / writeJSON).

import groovy.transform.Field

@Field final String REPO = 'nasa/opera-sds-pcm'
@Field final String BASE_BRANCH = 'develop'
@Field final String CONTEXT = 'jenkins/smoke-test-e2e'
@Field final String RETRY_LABEL = 'smoke-test-retry'
@Field final String TOKEN_CREDENTIALS_ID = 'opera-pcm-github-status-token'
@Field final List TRUSTED_ASSOCIATIONS = ['OWNER', 'MEMBER', 'COLLABORATOR']
// Nightly develop run (Jenkins controller local time): dispatched only when
// NIGHTLY_START_HOUR <= hour < NIGHTLY_END_HOUR.
@Field final int NIGHTLY_START_HOUR = 1
@Field final int NIGHTLY_END_HOUR = 6

// ---------------------------------------------------------------------------
// GitHub API
// ---------------------------------------------------------------------------

def withGitHub(Closure body) {
    withCredentials([string(credentialsId: TOKEN_CREDENTIALS_ID, variable: 'GH_TOKEN')]) {
        body()
    }
}

// Returns [code: int, json: parsed body or null, hasNext: boolean (Link rel="next")].
// Never throws on HTTP errors; callers check `code`. code == 0 means curl itself failed.
def ghRequest(String method, String path, Map body = null) {
    def tmp = pwd(tmp: true)
    def resp = "${tmp}/gh_resp.json"
    def hdr = "${tmp}/gh_hdr.txt"
    def dataArg = ''
    if (body != null) {
        writeJSON file: "${tmp}/gh_req.json", json: body
        dataArg = "--data @'${tmp}/gh_req.json'"
    }
    // Shebang so the shell runs without -x (no command echo).
    def out = sh(returnStdout: true, label: "GitHub ${method} ${path}", script: """#!/bin/bash
rm -f '${resp}' '${hdr}'
curl -sS -X ${method} -o '${resp}' -D '${hdr}' -w '%{http_code}' \\
  -H "Authorization: Bearer \${GH_TOKEN}" \\
  -H 'Accept: application/vnd.github+json' \\
  -H 'X-GitHub-Api-Version: 2022-11-28' \\
  ${dataArg} 'https://api.github.com${path}' || true
""").trim()
    int code = (out ==~ /.*\d{3}/) ? Integer.parseInt(out.substring(out.length() - 3)) : 0

    def json = null
    if (fileExists(resp)) {
        def text = readFile(resp).trim()
        if (text.startsWith('{') || text.startsWith('[')) {
            json = readJSON(text: text, returnPojo: true)
        }
    }
    boolean hasNext = method == 'GET' && fileExists(hdr) && hasNextLink(readFile(hdr))
    return [code: code, json: json, hasNext: hasNext]
}

// GET a list endpoint, following pagination (GitHub's default page size of 30 silently truncates).
def ghGetAll(String path) {
    def results = []
    def sep = path.contains('?') ? '&' : '?'
    int page = 1
    while (true) {
        def r = ghRequest('GET', "${path}${sep}per_page=100&page=${page}")
        if (r.code != 200) {
            error("GitHub GET ${path} (page ${page}) returned HTTP ${r.code}: ${r.json?.message ?: ''}")
        }
        results.addAll(r.json)
        if (!r.hasNext) {
            break
        }
        page++
        if (page > 50) {
            error("GitHub GET ${path}: more than 50 pages, giving up")
        }
    }
    return results
}

// Returns the HTTP code (201 on success).
def postStatus(String sha, String state, String description, String targetUrl) {
    def desc = description.length() > 140 ? description.substring(0, 140) : description
    def r = ghRequest('POST', "/repos/${REPO}/statuses/${sha}", [
        state      : state,
        description: desc,
        target_url : targetUrl,
        context    : CONTEXT,
    ])
    echo "GitHub status ${sha.substring(0, 7)}: ${state} '${desc}' -> HTTP ${r.code}"
    return r.code
}

// This SHA's statuses for CONTEXT, newest first.
def contextStatuses(String sha) {
    return filterContext(ghGetAll("/repos/${REPO}/commits/${sha}/statuses"))
}

// Create refs/heads/<name> at sha. Succeeds if it already exists at that sha; errors otherwise.
def createPinnedRef(String name, String sha) {
    def r = ghRequest('POST', "/repos/${REPO}/git/refs", [ref: "refs/heads/${name}".toString(), sha: sha])
    if (r.code == 201) {
        echo "Created branch ${name} -> ${sha}"
        return
    }
    if (r.code == 422) {
        def g = ghRequest('GET', "/repos/${REPO}/git/ref/heads/${name}")
        if (g.code == 200 && g.json?.object?.sha == sha) {
            echo "Branch ${name} already exists at ${sha}, reusing it"
            return
        }
        error("Branch ${name} already exists but does not point at ${sha} (GET returned HTTP ${g.code}, sha ${g.json?.object?.sha})")
    }
    error("Creating branch ${name} failed: HTTP ${r.code}: ${r.json?.message ?: ''}")
}

// Returns the HTTP code: 204 deleted, 404/422 already gone.
def deleteRef(String name) {
    def r = ghRequest('DELETE', "/repos/${REPO}/git/refs/heads/${name}")
    echo "Delete branch ${name} -> HTTP ${r.code}"
    return r.code
}

// Returns the HTTP code: 200 removed, 404 already gone.
def removeRetryLabel(def prNumber) {
    def r = ghRequest('DELETE', "/repos/${REPO}/issues/${prNumber}/labels/${RETRY_LABEL}")
    echo "Remove label ${RETRY_LABEL} from #${prNumber} -> HTTP ${r.code}"
    return r.code
}

// Duplicate-run guard (Claim Commit). Returns the claiming status, or null if this build may run.
// Another build claimed the SHA if the newest non-Queued status was posted after this build
// started (startIso) by a different build. Older results are ignored, so re-runs still go ahead.
def findClaim(String sha, String startIso, String buildUrl) {
    def s = firstNonQueued(contextStatuses(sha))
    if (s != null && s.created_at > startIso && s.target_url != buildUrl) {
        return s
    }
    return null
}

// ---------------------------------------------------------------------------
// Queue
// ---------------------------------------------------------------------------

// Returns [generatedAt, nightlyWindow, running, queued (dispatch order), recent, skipped, summaryLine].
// Each entry: [kind: 'pr'|'nightly', number, title, author, url, branch, sha, retry, queuedSince,
//              latest (newest CONTEXT status or null), ahead (queued only), reason (skipped only)].
def compute() {
    def now = sh(returnStdout: true, label: 'UTC now', script: 'date -u +%Y-%m-%dT%H:%M:%SZ').trim()
    int hour = Integer.parseInt(sh(returnStdout: true, label: 'local hour', script: 'date +%-H').trim())
    boolean nightlyWindow = hour >= NIGHTLY_START_HOUR && hour < NIGHTLY_END_HOUR

    def candidates = []
    def running = []
    def recent = []
    def skipped = []
    def seenShas = []

    def pulls = ghGetAll("/repos/${REPO}/pulls?state=open&base=${BASE_BRANCH}")
    for (pr in pulls) {
        def entry = prEntry(pr)
        def reason = skipReason(pr)
        if (reason) {
            entry.reason = reason
            skipped << entry
            continue
        }
        if (entry.sha in seenShas) {
            continue    // two PRs with the same head: test it once
        }
        seenShas << entry.sha

        def statuses = contextStatuses(entry.sha)
        entry.latest = statuses ? statuses[0] : null
        boolean retry = hasLabel(pr, RETRY_LABEL)

        if (isRunning(entry.latest)) {
            running << entry            // a retry label waits until the run finishes
        } else if (retry || entry.latest == null || isQueued(entry.latest)) {
            entry.retry = retry
            entry.queuedSince = oldestQueued(statuses) ?: now
            candidates << entry
        } else {
            recent << entry
        }
    }

    // Nightly develop run: develop's head, tested once per change, only inside the window.
    def br = ghRequest('GET', "/repos/${REPO}/branches/${BASE_BRANCH}")
    if (br.code != 200) {
        error("GitHub GET branch ${BASE_BRANCH} returned HTTP ${br.code}")
    }
    def dev = [kind: 'nightly', number: null, title: "Nightly ${BASE_BRANCH}", author: '',
               url: "https://github.com/${REPO}/tree/${BASE_BRANCH}".toString(),
               branch: BASE_BRANCH, sha: br.json.commit.sha, retry: false]
    def devStatuses = contextStatuses(dev.sha)
    dev.latest = devStatuses ? devStatuses[0] : null
    if (isRunning(dev.latest)) {
        running << dev
    } else if (dev.latest == null || isQueued(dev.latest)) {
        if (nightlyWindow && !(dev.sha in seenShas)) {
            dev.queuedSince = oldestQueued(devStatuses) ?: now
            candidates << dev
        }
    } else {
        recent << dev
    }

    def queued = sortQueue(candidates)
    for (int i = 0; i < queued.size(); i++) {
        queued[i].ahead = i
    }

    def q = [generatedAt: now, nightlyWindow: nightlyWindow, running: running, queued: queued,
             recent: recent, skipped: skipped]
    q.summaryLine = summaryLine(q)
    return q
}

// Refresh job only: bring each queued SHA's status in line with its queue position.
// Must run under lock('smoke-test-queue-state') with a fresh compute(), so it can't overwrite
// a "Running" status that dev-e2e-smoke posts under the same lock. Returns the number posted.
def syncQueuedStatuses(Map q, String targetUrl) {
    int posted = 0
    for (e in q.queued) {
        def desired = queuedDescription(e)
        def l = e.latest
        boolean post = (l == null) ||
                       (isQueued(l) && l.description != desired) ||
                       (e.retry && isFinal(l))     // retried PR: show Queued, not the old red
        if (post) {
            def code = postStatus(e.sha, 'pending', desired, targetUrl)
            if (code != 201) {
                unstable("Posting Queued status for ${entryLabel(e)} failed: HTTP ${code}")
            } else {
                posted++
            }
        }
    }
    return posted
}

// ---------------------------------------------------------------------------
// Pure helpers (@NonCPS: no pipeline steps inside)
// ---------------------------------------------------------------------------

@NonCPS
boolean hasNextLink(String headers) {
    return headers.readLines().any { it.toLowerCase().startsWith('link:') && it.contains('rel="next"') }
}

@NonCPS
List filterContext(List all) {
    return all.findAll { it.context == CONTEXT }.collect {
        [state: it.state, description: it.description ?: '', created_at: it.created_at, target_url: it.target_url]
    }
}

@NonCPS
boolean isQueued(Map s) {
    return s != null && s.description.startsWith('Queued')
}

@NonCPS
boolean isRunning(Map s) {
    return s != null && s.state == 'pending' && s.description.startsWith('Running')
}

@NonCPS
boolean isFinal(Map s) {
    return s != null && !isQueued(s) && !isRunning(s)
}

@NonCPS
Map firstNonQueued(List statuses) {
    return statuses.find { !isQueued(it) }
}

@NonCPS
String oldestQueued(List statuses) {
    return statuses.findAll { isQueued(it) }.collect { it.created_at }.min()
}

@NonCPS
Map prEntry(Map pr) {
    return [kind  : 'pr', number: pr.number, title: pr.title ?: '', author: pr.user?.login ?: '',
            url   : pr.html_url, branch: pr.head?.ref, sha: pr.head?.sha, retry: false]
}

// Eligibility. Skipping forks is the primary trust gate: only people with write access can push
// a branch to REPO. author_association is defense in depth.
@NonCPS
String skipReason(Map pr) {
    if (pr.head?.repo?.full_name != REPO) {
        return 'fork'
    }
    if (!(pr.author_association in TRUSTED_ASSOCIATIONS)) {
        return "untrusted author (${pr.author_association})".toString()
    }
    if (pr.draft) {
        return 'draft'
    }
    return null
}

@NonCPS
boolean hasLabel(Map pr, String name) {
    return (pr.labels ?: []).any { it.name == name }
}

// Retry first, then the nightly develop run, then FIFO by first-queued time, then PR number.
@NonCPS
List sortQueue(List candidates) {
    return candidates.sort(false) { a, b ->
        (queueRank(a) <=> queueRank(b)) ?:
            (a.queuedSince <=> b.queuedSince) ?:
            ((a.number ?: 0) <=> (b.number ?: 0))
    }
}

@NonCPS
int queueRank(Map e) {
    return e.retry ? 0 : (e.kind == 'nightly' ? 1 : 2)
}

@NonCPS
String queuedDescription(Map e) {
    return "Queued — ${e.retry ? 'retry, ' : ''}${e.ahead} ahead".toString()
}

@NonCPS
String entryLabel(Map e) {
    def sha7 = e.sha ? e.sha.substring(0, 7) : '?'
    return e.kind == 'nightly' ? "${e.branch} ${sha7}".toString() : "#${e.number} ${sha7}".toString()
}

// e.g. "▶ #1601 abc1234 | 3 queued | 2 draft, 1 fork skipped"
@NonCPS
String summaryLine(Map q) {
    def parts = []
    if (q.running) {
        parts << '▶ ' + q.running.collect { entryLabel(it) }.join(', ')
    }
    parts << "${q.queued.size()} queued".toString()
    if (q.skipped) {
        def counts = q.skipped.groupBy { it.reason.split(' ')[0] }.collect { k, v -> "${v.size()} ${k}" }
        parts << counts.join(', ') + ' skipped'
    }
    return parts.join(' | ')
}

@NonCPS
String esc(def s) {
    return (s == null ? '' : s.toString())
        .replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;').replace('"', '&quot;')
}

@NonCPS
String link(String url, def text) {
    return url ? "<a href=\"${esc(url)}\">${esc(text)}</a>" : esc(text)
}

@NonCPS
String entryCell(Map e) {
    if (e.kind == 'nightly') {
        return link(e.url, e.title)
    }
    return link(e.url, "#${e.number}") + ' ' + esc(e.title)
}

@NonCPS
String shaCell(Map e) {
    return e.sha ? link("https://github.com/${REPO}/commit/${e.sha}", e.sha.substring(0, 7)) : ''
}

@NonCPS
String table(List headers, List rows) {
    if (!rows) {
        return '<p><i>none</i></p>'
    }
    def sb = new StringBuilder('<table border="1" cellpadding="4" cellspacing="0">\n<tr>')
    headers.each { sb << "<th>${esc(it)}</th>" }
    sb << '</tr>\n'
    rows.each { row ->
        sb << '<tr>'
        row.each { sb << "<td>${it}</td>" }    // cells are already escaped
        sb << '</tr>\n'
    }
    sb << '</table>\n'
    return sb.toString()
}

// Plain HTML, no JS or CSS: Jenkins's default Content-Security-Policy strips them.
@NonCPS
String renderHtml(Map q, String buildNumber, String buildUrl) {
    def runningRows = q.running.collect { e ->
        [entryCell(e), esc(e.author), shaCell(e), esc(e.latest?.created_at), link(e.latest?.target_url, 'build')]
    }
    def queuedRows = q.queued.collect { e ->
        [esc(e.ahead + 1), entryCell(e), esc(e.author), shaCell(e), esc(e.queuedSince), e.retry ? 'retry' : '']
    }
    def recentRows = q.recent.collect { e ->
        [entryCell(e), shaCell(e), esc("${e.latest?.state}: ${e.latest?.description}"),
         esc(e.latest?.created_at), link(e.latest?.target_url, 'build')]
    }
    def skippedRows = q.skipped.collect { e -> [entryCell(e), esc(e.author), esc(e.reason)] }

    return """<html><head><meta charset="utf-8"><title>Smoke Test Queue</title></head><body>
<h1>Smoke Test Queue</h1>
<p>PRs against <code>${esc(BASE_BRANCH)}</code> in ${esc(REPO)}, tested one at a time (status context <code>${esc(CONTEXT)}</code>).
Nightly <code>${esc(BASE_BRANCH)}</code> window: ${NIGHTLY_START_HOUR}:00&ndash;${NIGHTLY_END_HOUR}:00 Jenkins local time
(currently ${q.nightlyWindow ? 'open' : 'closed'}). Re-run a PR with the <code>${esc(RETRY_LABEL)}</code> label.</p>
<h2>Running (${q.running.size()})</h2>
${table(['PR', 'Author', 'SHA', 'Started (UTC)', 'Build'], runningRows)}
<h2>Queued (${q.queued.size()})</h2>
${table(['#', 'PR', 'Author', 'SHA', 'Queued since (UTC)', 'Retry'], queuedRows)}
<h2>Recent results (${q.recent.size()})</h2>
${table(['PR', 'SHA', 'Result', 'Finished (UTC)', 'Build'], recentRows)}
<h2>Skipped (${q.skipped.size()})</h2>
${table(['PR', 'Author', 'Reason'], skippedRows)}
<hr><p>Generated ${esc(q.generatedAt)} by ${link(buildUrl, "build #${buildNumber}")}.</p>
</body></html>
"""
}

return this
