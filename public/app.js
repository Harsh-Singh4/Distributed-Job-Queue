import { uploadVideo } from "./multipart.js";

const form = document.querySelector("#upload-form");
const fileInput = document.querySelector("#video");
const fileName = document.querySelector("#file-name");
const outputSizes = Array.from(form.querySelectorAll(".output-height"));
const priority = document.querySelector("#priority");
const submit = document.querySelector("#submit");
const pauseUpload = document.querySelector("#pause-upload");
const uploadMessage = document.querySelector("#upload-message");
const queueError = document.querySelector("#queue-error");
const queueCount = document.querySelector("#queue-count");
const emptyJobs = document.querySelector("#empty-jobs");
const jobList = document.querySelector("#jobs");
const template = document.querySelector("#job-template");
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const labels = { queued: "Queued", running: "Encoding", succeeded: "Ready", failed: "Failed" };
const priorityLabels = { low: "Low", normal: "Normal", high: "High" };
let uploadController;
let submissionKey;
let isSignedIn = false;
const authForm = document.querySelector("#auth-form");
const authPanel = document.querySelector("#auth-panel");
const authMessage = document.querySelector("#auth-message");
const signedPanel = document.querySelector("#signed-in");
const username = document.querySelector("#username");
const password = document.querySelector("#password");
const setupCode = document.querySelector("#setup-code");
const authSubmit = document.querySelector("#auth-submit");
const setupField = document.querySelector("#setup-field");
const setupToggle = document.querySelector("#setup-toggle");
const signOut = document.querySelector("#sign-out");

function accountView(account) {
  isSignedIn = Boolean(account);
  authPanel.hidden = isSignedIn;
  signedPanel.hidden = !isSignedIn;
  document.querySelector("#signed-user").textContent = account?.username ?? "";
  if (!isSignedIn) {
    uploadController?.abort();
    submissionKey = undefined;
    jobList.replaceChildren();
    form.reset();
    fileName.textContent = "Choose a file";
    setUploadMessage("");
    updateUploadControls();
  }
}

setupToggle.addEventListener("click", () => {
  setupField.hidden = !setupField.hidden;
  setupCode.required = !setupField.hidden;
  authSubmit.textContent = setupField.hidden ? "Sign in" : "Set password";
  setupToggle.textContent = setupField.hidden ? "Use a setup code" : "Use an existing password";
  password.autocomplete = setupField.hidden ? "current-password" : "new-password";
  authMessage.textContent = "";
});

authForm.addEventListener("submit", async (event) => {
  event.preventDefault();
  authSubmit.disabled = true;
  try {
    const payload = { username: username.value.trim().toLowerCase(), password: password.value };
    if (!setupField.hidden) payload.code = setupCode.value.trim();
    const response = await fetch(setupField.hidden ? "/auth/login" : "/auth/enroll", {
      method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
    });
    if (!response.ok) throw new Error((await response.json()).error);
    authForm.reset();
    if (!setupField.hidden) setupToggle.click();
    await refreshSession();
  } catch (error) {
    authMessage.textContent = error.message || "Sign-in is unavailable.";
  } finally {
    authSubmit.disabled = false;
  }
});

signOut.addEventListener("click", async () => {
  signOut.disabled = true;
  try {
    const response = await fetch("/auth/logout", { method: "POST" });
    if (!response.ok) throw new Error();
    accountView(null);
    authMessage.textContent = "";
  } catch {
    setUploadMessage("Could not sign out. Try again.", true);
  } finally {
    signOut.disabled = false;
  }
});

async function refreshSession() {
  const response = await fetch("/auth/session");
  if (response.status === 401) accountView(null);
  else if (response.ok) accountView(await response.json());
}

function updateUploadControls() {
  const uploading = Boolean(uploadController);
  submit.disabled = uploading || fileInput.files.length === 0 || !outputSizes.some((input) => input.checked);
  submit.textContent = submissionKey && !uploading ? "Resume upload" : "Queue conversion";
  pauseUpload.hidden = !uploading;
  fileInput.disabled = uploading;
  priority.disabled = uploading;
  for (const input of outputSizes) input.disabled = uploading;
}

form.addEventListener("change", () => {
  if (submissionKey) setUploadMessage("");
  submissionKey = undefined;
  fileName.textContent = fileInput.files[0]?.name ?? "Choose a file";
  updateUploadControls();
});

pauseUpload.addEventListener("click", () => uploadController?.abort());

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (uploadController || fileInput.files.length !== 1) return;

  const heights = outputSizes.filter((input) => input.checked).map((input) => input.value).join(",");
  submissionKey ??= crypto.randomUUID();
  uploadController = new AbortController();
  const { signal } = uploadController;
  updateUploadControls();
  setUploadMessage("Checking upload progress…");
  try {
    const result = await uploadVideo(submissionKey, fileInput.files[0], heights, priority.value, signal, (saved, total) => {
      setUploadMessage(saved === total ? "Checking the video…" : saved + " of " + total + " parts uploaded.");
    });
    submissionKey = undefined;
    form.reset();
    fileName.textContent = "Choose a file";
    const count = result.renditions?.length ?? 1;
    setUploadMessage(count === 1 ? "Video queued." : count + " output sizes queued.");
  } catch (error) {
    if (signal.aborted) {
      setUploadMessage("Upload paused. Resume to send the remaining parts.");
    } else if (error.status === 410 || error.status === 422) {
      submissionKey = undefined;
      setUploadMessage(error.message, true);
    } else {
      setUploadMessage(error.message === "Failed to fetch"
        ? "Connection interrupted. Resume to send the remaining parts."
        : error.message || "Upload failed.", true);
    }
  } finally {
    uploadController = undefined;
    updateUploadControls();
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
    if (!isSignedIn) return;
    const response = await fetch("/jobs");
    if (response.status === 401) {
      accountView(null);
      authMessage.textContent = "Your session expired. Sign in again.";
      return;
    }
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

void refreshSession().catch(() => { authMessage.textContent = "Sign-in is unavailable. Reload to try again."; });
void pollJobs();
