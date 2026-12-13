const form = document.querySelector("#upload-form");
const fileInput = document.querySelector("#video");
const fileName = document.querySelector("#file-name");
const submit = document.querySelector("#submit");
const uploadMessage = document.querySelector("#upload-message");
const queueError = document.querySelector("#queue-error");
const queueCount = document.querySelector("#queue-count");
const emptyJobs = document.querySelector("#empty-jobs");
const jobList = document.querySelector("#jobs");
const template = document.querySelector("#job-template");
const dateFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const labels = { queued: "Queued", running: "Encoding", succeeded: "Ready", failed: "Failed" };
let uploading = false;

fileInput.addEventListener("change", () => {
  fileName.textContent = fileInput.files[0]?.name ?? "Choose a file";
  submit.disabled = uploading || fileInput.files.length === 0;
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  if (uploading || fileInput.files.length !== 1) return;

  const formData = new FormData(form);
  uploading = true;
  submit.disabled = true;
  fileInput.disabled = true;
  setUploadMessage("Uploading and checking the video…");
  try {
    const response = await fetch("/jobs", { method: "POST", body: formData });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error ?? "Upload failed.");
    form.reset();
    fileName.textContent = "Choose a file";
    setUploadMessage("Video queued.");
  } catch (error) {
    setUploadMessage(error.message || "Upload failed.", true);
  } finally {
    uploading = false;
    fileInput.disabled = false;
    submit.disabled = fileInput.files.length === 0;
  }
});

function setUploadMessage(message, isError = false) {
  uploadMessage.textContent = message;
  uploadMessage.classList.toggle("error", isError);
}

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
    if (row.dataset.state !== job.state) {
      row.dataset.state = job.state;
      row.querySelector("h3").textContent = job.fileName;
      row.querySelector(".job-time").textContent = dateFormat.format(new Date(job.createdAt));
      const status = row.querySelector(".status");
      status.dataset.state = job.state;
      status.textContent = labels[job.state];
      const error = row.querySelector(".job-error");
      error.textContent = job.error ?? "";
      error.hidden = !job.error;
      const download = row.querySelector(".download");
      if (job.downloadUrl) download.href = job.downloadUrl;
      download.hidden = !job.downloadUrl;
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
