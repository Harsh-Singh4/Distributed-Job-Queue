const form = document.querySelector("#upload-form");
const fileInput = document.querySelector("#video");
const fileName = document.querySelector("#file-name");
const outputSizes = Array.from(form.querySelectorAll(".output-height"));
const priority = document.querySelector("#priority");
const submit = document.querySelector("#submit");
const uploadMessage = document.querySelector("#upload-message");
const queueError = document.querySelector("#queue-error");
const queueCount = document.querySelector("#queue-count");
const emptyJobs = document.querySelector("#empty-jobs");
const jobList = document.querySelector("#jobs");
const template = document.querySelector("#job-template");
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const labels = { queued: "Queued", running: "Encoding", succeeded: "Ready", failed: "Failed" };
const priorityLabels = { low: "Low", normal: "Normal", high: "High" };
let uploading = false;
let submissionKey;

form.addEventListener("change", () => {
  submissionKey = undefined;
  fileName.textContent = fileInput.files[0]?.name ?? "Choose a file";
  submit.disabled = uploading || fileInput.files.length === 0 || !outputSizes.some((input) => input.checked);
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (uploading || fileInput.files.length !== 1) return;

  submissionKey ??= crypto.randomUUID();
  const formData = new FormData(form);
  formData.set("heights", outputSizes.filter((input) => input.checked).map((input) => input.value).join(","));
  uploading = true;
  submit.disabled = true;
  fileInput.disabled = true;
  priority.disabled = true;
  for (const input of outputSizes) input.disabled = true;
  setUploadMessage("Uploading and checking the video…");
  try {
    const response = await fetch("/jobs", {
      method: "POST",
      headers: { "Idempotency-Key": submissionKey },
      body: formData,
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error ?? "Upload failed.");
    submissionKey = undefined;
    form.reset();
    fileName.textContent = "Choose a file";
    const count = result.renditions?.length ?? 1;
    if (response.headers.get("Idempotency-Replayed") === "true") {
      setUploadMessage("This upload was already accepted. See its status below.");
    } else {
      setUploadMessage(count === 1 ? "Video queued." : count + " output sizes queued.");
    }
  } catch (error) {
    setUploadMessage(error.message || "Upload failed.", true);
  } finally {
    uploading = false;
    fileInput.disabled = false;
    priority.disabled = false;
    for (const input of outputSizes) input.disabled = false;
    submit.disabled = fileInput.files.length === 0 || !outputSizes.some((input) => input.checked);
  }
});

function setUploadMessage(message, isError = false) {
  uploadMessage.textContent = message;
  uploadMessage.classList.toggle("error", isError);
}

jobList.addEventListener("click", async (event) => {
  const button = event.target.closest("button.retry");
  if (!button || button.disabled) return;

  const id = button.closest(".job").dataset.id;
  button.disabled = true;
  try {
    const response = await fetch("/jobs/" + id + "/retry", { method: "POST" });
    const job = await response.json();
    if (!response.ok) throw new Error(job.error ?? "Retry failed.");
    setUploadMessage("Video queued again.");
  } catch (error) {
    setUploadMessage(error.message || "Retry failed.", true);
  } finally {
    button.disabled = false;
  }
});

function renderJobs(jobs) {
  const active = jobs.filter((job) => job.state === "queued" || job.state === "running").length;
  queueCount.textContent = active ? active + " active" : "";
  emptyJobs.hidden = jobs.length > 0;

  // Reuse rows so a polling update keeps focus on a download link.
  const existing = new Map(Array.from(jobList.children, (row) => [row.dataset.id, row]));
  let position = jobList.firstElementChild;
  for (const job of jobs) {
    const row = existing.get(job.id) ?? template.content.firstElementChild.cloneNode(true);
    row.dataset.id = job.id;
    existing.delete(job.id);
    const meta = [dateFormat.format(new Date(job.createdAt))];
    if (job.priority) meta.push(priorityLabels[job.priority] + " priority");
    if (job.segmentTotal) meta.push(job.segmentsDone + "/" + job.segmentTotal + " segments saved");
    if (!job.segmentTotal && job.uploadId) meta.push("Whole-file conversion");
    if (job.attemptCount > 0) meta.push((job.phase === "assemble" ? "Assembly attempt " : "Attempt ") + job.attemptCount);
    if (job.workerId && job.state !== "queued") meta.push(job.workerId);
    const details = meta.join(" · ");
    if (row.querySelector(".job-time").textContent !== details) {
      row.querySelector(".job-time").textContent = details;
    }

    const view = job.state + ":" + job.phase;
    if (row.dataset.view !== view) {
      row.dataset.view = view;
      row.querySelector("h3").textContent = job.fileName + (job.uploadId ? " · " + job.targetHeight + "p" : "");
      const status = row.querySelector(".status");
      status.dataset.state = job.state;
      status.textContent = job.state === "running" && job.phase === "assemble" ? "Assembling" : labels[job.state];
      const error = row.querySelector(".job-error");
      error.textContent = job.error ?? "";
      error.hidden = !job.error || job.state === "running";
      const download = row.querySelector(".download");
      if (job.downloadUrl) download.href = job.downloadUrl;
      download.hidden = !job.downloadUrl;
      row.querySelector(".retry").hidden = job.state !== "failed";
    }
    if (row !== position) jobList.insertBefore(row, position);
    position = row.nextElementSibling;
  }
  for (const row of existing.values()) row.remove();
}

async function pollJobs() {
  try {
    const response = await fetch("/jobs");
    if (!response.ok) throw new Error("Job status is unavailable.");
    renderJobs(await response.json());
    queueError.hidden = true;
  } catch {
    queueError.textContent = "Job status is unavailable. Reconnecting…";
    queueError.hidden = false;
  } finally {
    window.setTimeout(pollJobs, 1800);
  }
}

void pollJobs();
