import React, { useEffect, useRef, useState } from "react";
import { createRoot } from "react-dom/client";
import "./style.css";

const api = "/api/v1/jobs";
const presets = {
  "resize-720p": "Resize to 720p",
  "compress-1080p": "Compress to 1080p",
  "transcode-mp4": "Transcode to MP4",
};
const labels = {
  SUBMITTED: "Queued",
  PREPARING: "Partitioning",
  PROCESSING: "Processing",
  FINALIZING: "Merging",
  COMPLETED: "Completed",
  FAILED: "Failed",
  RUNNING: "Running",
  SUCCEEDED: "Accepted",
  QUEUED: "Queued",
};
const nameOf = (j) => j.filename || "Video · " + j.id.slice(0, 8);
const stamp = (value) =>
  new Date(value).toLocaleTimeString([], {
    hour: "2-digit",
    minute: "2-digit",
    second: "2-digit",
  });

function App() {
  const [fleet, setFleet] = useState([]);
  const [showOffline, setShowOffline] = useState(false);
  const [analytics, setAnalytics] = useState([]);
  const [policy, setPolicy] = useState("round-robin");
  const [token, setToken] = useState(sessionStorage.getItem("mg-token") || "");
  const [key, setKey] = useState("");
  const [jobs, setJobs] = useState([]),
    [selected, select] = useState(""),
    [job, setJob] = useState(null);
  const [sync, setSync] = useState("Connecting"),
    [error, setError] = useState(""),
    [authError, setAuthError] = useState("");
  const [file, setFile] = useState(null),
    [preset, setPreset] = useState("resize-720p"),
    [busy, setBusy] = useState("");
  const [preview, setPreview] = useState(""),
    [mediaBusy, setMediaBusy] = useState(false);
  const pick = useRef(),
    current = useRef(selected);
  current.current = selected;
  async function call(url, options = {}, credential = token) {
    const res = await fetch(url, {
      ...options,
      headers: { Authorization: "Bearer " + credential, ...options.headers },
    });
    if (!res.ok)
      throw new Error(
        (await res.json().catch(() => ({}))).detail ||
          "Request failed (" + res.status + ")",
      );
    return res;
  }
  useEffect(() => {
    if (!token) return;
    let alive = true,
      timer;
    async function poll() {
      try {
        const list = await (await call(api)).json();
        const nodes = await (await call("/api/v1/workers")).json();
        const stats = await (await call("/api/v1/analytics")).json();
        const id = selected || list[0]?.id;
        if (alive) {
          setJobs(list);
          setFleet(nodes);
          setAnalytics(stats);
          setSync("Connected");
          if (!selected && id) select(id);
        }
      } catch {
        if (alive) setSync("Connection lost");
      }
      if (alive) timer = setTimeout(poll, 1000);
    }
    poll();
    return () => {
      alive = false;
      clearTimeout(timer);
    };
  }, [token, selected]);
  useEffect(() => {
    if (!token || !selected) return;
    const controller = new AbortController();
    let retry;
    let lastEventId = "";
    async function listen() {
      try {
        const response = await call(api + "/" + selected + "/events", {
          signal: controller.signal, headers: lastEventId ? { "Last-Event-ID": lastEventId } : {},
        });
        const reader = response.body.pipeThrough(new TextDecoderStream()).getReader();
        let buffer = "";
        while (!controller.signal.aborted) {
          const { value, done } = await reader.read();
          if (done) break;
          buffer += value;
          const messages = buffer.split("\n\n");
          buffer = messages.pop();
          for (const message of messages) {
            const id = message.split("\n").find((line) => line.startsWith("id: "));
            if (id) lastEventId = id.slice(4);
            const data = message.split("\n").find((line) => line.startsWith("data: "));
            if (data && message.includes("event: snapshot")) setJob(JSON.parse(data.slice(6)));
          }
        }
      } catch (error) {
        if (!controller.signal.aborted) setSync("Reconnecting");
      }
      if (!controller.signal.aborted) retry = setTimeout(listen, 2000);
    }
    listen();
    return () => { controller.abort(); clearTimeout(retry); };
  }, [token, selected]);
  useEffect(() => {
    setPreview("");
    setError("");
  }, [selected]);
  useEffect(
    () => () => {
      if (preview) URL.revokeObjectURL(preview);
    },
    [preview],
  );
  async function connect(e) {
    e.preventDefault();
    try {
      const value = key.trim();
      await call(api, {}, value);
      sessionStorage.setItem("mg-token", value);
      setToken(value);
      setKey("");
      setAuthError("");
    } catch {
      setAuthError("Could not connect. Check your token and try again.");
    }
  }
  async function submit(sample) {
    setError("");
    setBusy(sample ? "Loading sample…" : "Uploading…");
    try {
      let media = file;
      if (sample) {
        const res = await fetch("/sample.mp4");
        if (!res.ok) throw new Error("Sample unavailable");
        media = new File([await res.blob()], "Signal test.mp4", {
          type: "video/mp4",
        });
      }
      if (media.size > 512 * 1024 * 1024 || !media.size)
        throw new Error("Choose a nonempty file under 512 MiB.");
      const data = new FormData();
      data.append("preset", preset);
      data.append("scheduler_policy", policy);
      data.append("file", media);
      const result = await (
        await call(api, { method: "POST", body: data })
      ).json();
      setJob(null);
      select(result.job_id);
      setFile(null);
      pick.current.value = "";
    } catch (e) {
      setError(String(e.message));
    } finally {
      setBusy("");
    }
  }
  async function loadMedia() {
    const id = selected;
    setMediaBusy(true);
    setError("");
    try {
      const blob = await (await call(api + "/" + id + "/download")).blob();
      if (current.current === id) setPreview(URL.createObjectURL(blob));
    } catch (e) {
      setError(String(e.message));
    } finally {
      setMediaBusy(false);
    }
  }
  const detail = job?.id === selected ? job : null;
  const segments = detail?.segments || [],
    done = segments.filter((s) => s.status === "SUCCEEDED").length;
  const workers = [...new Set(segments.map((s) => s.worker).filter(Boolean))];
  const percent = segments.length
    ? Math.round((100 * done) / segments.length)
    : 0;
  return (
    <>
      <header>
        <div className="brand">
          <i className="logo" aria-hidden="true">
            <b />
            <b />
            <b />
          </i>
          MediaGrid
        </div>
        <span className="divider" />
        <span className="headlabel">Processing console</span>
        <span
          className={
            "connection " + (sync === "Connected" && token ? "online" : "")
          }
        >
          <i />
          {token ? sync : "Locked"}
        </span>
      </header>
      <main>
        <div className="mast">
          <div>
            <h1>Processing overview</h1>
          </div>
          <span className="local">Local cluster</span>
        </div>
        {!token ? (
          <section className="login">
            <h2>Connect to MediaGrid</h2>
            <p>
              Enter the API token from your project’s .env file to view jobs and
              start processing.
            </p>
            <form onSubmit={connect}>
              <label>
                Access token
                <input
                  type="password"
                  autoComplete="off"
                  value={key}
                  onChange={(e) => setKey(e.target.value)}
                  required
                />
              </label>
              <button>Connect workspace</button>
            </form>
            {authError && <p role="alert">{authError}</p>}
          </section>
        ) : (
          <>
            <div className="metrics">
              {[
                ["Jobs submitted", jobs.length],
                [
                  "In progress",
                  jobs.filter(
                    (j) => !["FAILED", "COMPLETED"].includes(j.status),
                  ).length,
                ],
                [
                  "Completed",
                  jobs.filter((j) => j.status === "COMPLETED").length,
                ],
              ].map(([label, n]) => (
                <div key={label}>
                  <small>{label}</small>
                  <strong>{String(n).padStart(2, "0")}</strong>
                </div>
              ))}
            </div>
            <section><details open><summary><strong>Worker fleet</strong> · {fleet.filter(w=>w.online).length} online</summary>
              <button className="secondary" onClick={() => setShowOffline(!showOffline)}>
                {showOffline ? "Hide offline workers" : "Show offline workers"}
              </button>
              <div className="fleet">{fleet.filter(w => showOffline || w.online).map(w=><article key={w.id}>
                <div className="sectionhead"><code>{w.id}</code><em>{!w.online?"Offline":w.activity?"Busy":"Online"}</em></div>
                <label>CPU · {Math.round(w.cpu*100)}% of {w.cores} cores<progress value={w.cpu} max="1"/></label>
                <label>Memory available · {(w.memory_free/2**30).toFixed(2)} / {(w.memory_total/2**30).toFixed(2)} GiB<progress value={w.memory_free} max={w.memory_total}/></label>
                <small>{w.free_slots}/1 slots free · Last heartbeat {stamp(w.heartbeat)}</small>
                {w.online && w.activity && <p>{w.activity}</p>}
              </article>)}</div>{!fleet.some(w => showOffline || w.online) && <p>No workers online.</p>}
            </details></section>
            <section><div className="sectionhead"><h2>Recorded job durations</h2></div>
              {analytics.length ? <div className="fleet">{analytics.map(stat => <article key={stat.policy}>
                <strong>{stat.policy === "round-robin" ? "Round-robin" : "Resource-aware"}</strong>
                <p>{Number(stat.average_seconds).toFixed(1)} s average · {stat.jobs} completed {stat.jobs === 1 ? "job" : "jobs"}</p>
                <small>Fastest {Number(stat.fastest_seconds).toFixed(1)} s</small>
              </article>)}</div> : <p>Durations appear after a new job completes.</p>}
              <small>Jobs can differ in input and hardware. Use matched trials for comparisons.</small>
            </section>
            <div className="columns">
              <div>
                <section>
                  <div className="sectionhead">
                    <h2>New processing job</h2>
                    <span className="tag">MP4 · MOV · MKV</span>
                  </div>
                  <label
                    className="picker"
                    onDragOver={(e) => e.preventDefault()}
                    onDrop={(e) => {
                      e.preventDefault();
                      setFile(e.dataTransfer.files[0] || null);
                    }}
                  >
                    <input
                      ref={pick}
                      type="file"
                      accept="video/mp4,video/quicktime,video/x-matroska,.mp4,.mov,.mkv"
                      onChange={(e) => setFile(e.target.files[0] || null)}
                    />
                    <b aria-hidden="true">↑</b>
                    <strong>
                      {file?.name || "Choose a video or drop it here"}
                    </strong>
                    <span>
                      {file
                        ? (file.size / 1048576).toFixed(1) + " MiB"
                        : "MP4, MOV or H.264/AAC MKV · up to 512 MiB"}
                    </span>
                  </label>
                  <label>
                    Output preset
                    <select
                      value={preset}
                      onChange={(e) => setPreset(e.target.value)}
                    >
                      {Object.entries(presets).map(([k, v]) => (
                        <option key={k} value={k}>
                          {v}
                        </option>
                      ))}
                    </select>
                  </label>
                  <label>Scheduling policy<select value={policy} onChange={e=>setPolicy(e.target.value)}>
                    <option value="round-robin">Round-robin</option><option value="resource-aware">Resource-aware</option>
                  </select></label>
                  <div className="actions">
                    <button
                      disabled={!file || !!busy}
                      onClick={() => submit(false)}
                    >
                      {busy || "Start processing"}
                    </button>
                    <button
                      className="secondary"
                      disabled={!!busy}
                      onClick={() => submit(true)}
                    >
                      Run sample
                    </button>
                  </div>
                </section>
                <section>
                  <div className="sectionhead">
                    <h2>Job history</h2>
                    <span className="tag">{jobs.length}</span>
                  </div>
                  <div className="history">
                    {jobs.map((j) => (
                      <button
                        key={j.id}
                        className={
                          "row " + (selected === j.id ? "selected" : "")
                        }
                        onClick={() => select(j.id)}
                      >
                        <span>
                          {nameOf(j)}
                          <small>{j.id.slice(0, 8)}</small>
                        </span>
                        <em data-state={j.status}>{labels[j.status]}</em>
                      </button>
                    ))}
                    {!jobs.length && <p>No jobs submitted yet.</p>}
                  </div>
                </section>
              </div>
              <section className="detail">
                <div className="sectionhead">
                  <small>JOB MONITOR</small>
                  {detail && (
                    <em data-state={detail.status}>{labels[detail.status]}</em>
                  )}
                </div>
                <h2>
                  {detail
                    ? nameOf(detail)
                    : selected
                      ? "Loading job…"
                      : "Waiting for a job"}
                </h2>
                {detail ? (
                  <>
                    <p>
                      {presets[detail.preset]}{" "}
                      <span className="muted"> / </span>{" "}
                      <code>{detail.id.slice(0, 8)}</code>
                      {detail.scheduler_policy && <span> · {detail.scheduler_policy}</span>}
                    </p>
                    <div className="pipeline">
                      {[
                        "SUBMITTED",
                        "PREPARING",
                        "PROCESSING",
                        "FINALIZING",
                        "COMPLETED",
                      ].map((s, i) => (
                        <span
                          key={s}
                          className={s === detail.status ? "active" : ""}
                        >
                          <b>{i + 1}</b>
                          {["Queue", "Split", "Process", "Merge", "Ready"][i]}
                        </span>
                      ))}
                    </div>
                    <div className="sectionhead">
                      <h3>Segment progress</h3>
                      <strong className="accent">
                        {done} / {segments.length}
                      </strong>
                    </div>
                    <progress
                      max="100"
                      value={percent}
                      aria-label="Accepted segment percentage"
                    />
                    {segments.length ? (
                      <>
                        <div className="tiles">
                          {segments.map((s) => (
                            <span
                              title={
                                "Segment " +
                                (s.idx + 1) +
                                " · " +
                                labels[s.status]
                              }
                              data-state={s.status}
                              key={s.idx}
                            >
                              {String(s.idx + 1).padStart(2, "0")}
                            </span>
                          ))}
                        </div>
                        <h3>Worker activity</h3>
                        <div className="tablewrap">
                          <table>
                            <thead>
                              <tr>
                                {["Segment", "Worker", "Attempt", "State"].map(
                                  (t) => (
                                    <th key={t}>{t}</th>
                                  ),
                                )}
                              </tr>
                            </thead>
                            <tbody>
                              {segments.map((s) => (
                                <tr key={s.idx}>
                                  <td>{String(s.idx + 1).padStart(2, "0")}</td>
                                  <td>
                                    <code>{s.worker?.slice(0, 12) || "—"}</code>
                                    {s.started_at && (
                                      <small>{stamp(s.started_at)}</small>
                                    )}
                                  </td>
                                  <td>{s.attempts || "—"}</td>
                                  <td>
                                    <em data-state={s.status}>
                                      {labels[s.status]}
                                    </em>
                                  </td>
                                </tr>
                              ))}
                            </tbody>
                          </table>
                        </div>
                        <p>
                          {workers.length}{" "}
                          {workers.length === 1 ? "worker" : "workers"} across
                          latest attempts
                        </p>
                      </>
                    ) : (
                      <p>
                        {detail.status === "COMPLETED"
                          ? "This job has no recorded segment history."
                          : "Segment records appear after partitioning."}
                      </p>
                    )}
                    {!!detail.assignments?.length && <><h3>Assignment history</h3>
                      {detail.assignments.map(a=><details className="attempt" key={a.idx+"-"+a.attempt}>
                        <summary>Segment {a.idx+1} · Attempt {a.attempt} · {a.outcome.toLowerCase()}</summary>
                        {a.lease_until && <p>Lease {a.outcome === "EXPIRED" ? "expired" : "deadline"} at {stamp(a.lease_until)}{a.rejected_at && <> ? Late result rejected at {stamp(a.rejected_at)}</>}</p>}
                        <p><code>{a.worker}</code> · {a.policy}<br/>{a.reason}</p>
                        <small>{stamp(a.started_at)} — {a.ended_at ? stamp(a.ended_at) : "In progress"}</small>
                        {a.candidates.map(c=><div key={c.worker}><code>{c.worker}</code> · CPU {Math.round(c.cpu*100)}% · Memory free {Math.round(c.memory_ratio*100)}% · Score {c.score.toFixed(3)}</div>)}
                      </details>)}</>}
                    {detail.error && <p role="alert">{detail.error}</p>}
                    {detail.status === "COMPLETED" &&
                      (preview ? (
                        <>
                          <video controls src={preview} />
                          <a
                            href={preview}
                            download={"mediagrid-" + selected + ".mp4"}
                          >
                            Download MP4 ↓
                          </a>
                        </>
                      ) : (
                        <button
                          className="secondary"
                          disabled={mediaBusy}
                          onClick={loadMedia}
                        >
                          {mediaBusy ? "Loading output…" : "Preview & download"}
                        </button>
                      ))}
                  </>
                ) : (
                  <p>
                    Upload a video or run the sample to follow its segments
                    through the cluster.
                  </p>
                )}
              </section>
            </div>
            {error && (
              <p role="alert" className="notice">
                {error}
              </p>
            )}
            <footer>
              MediaGrid{" "}
              <button
                className="text"
                onClick={() => {
                  sessionStorage.removeItem("mg-token");
                  location.reload();
                }}
              >
                Disconnect
              </button>
            </footer>
          </>
        )}
      </main>
    </>
  );
}
createRoot(document.getElementById("root")).render(<App />);
