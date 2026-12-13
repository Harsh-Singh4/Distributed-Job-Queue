async function uploadJson(url, options) {
  const response = await fetch(url, options);
  if (response.status === 204) return;
  if (!response.headers.get("Content-Type")?.includes("application/json") && [502, 503, 504].includes(response.status)) {
    throw new Error("The queue API is temporarily unavailable. Resume to continue.");
  }
  const data = await response.json();
  if (!response.ok) {
    const wait = response.headers.get("Retry-After");
    const message = data.code === "rate_limited" && wait
      ? "Too many requests. Wait " + wait + " seconds, then resume."
      : data.error ?? "The upload could not continue.";
    const error = new Error(message);
    error.status = response.status;
    throw error;
  }
  return data;
}

export async function uploadVideo(id, file, heights, priority, signal, onProgress) {
  await uploadJson("/clients", { method: "POST", signal });
  const url = "/uploads/" + id;
  const session = await uploadJson(url, {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ fileName: file.name, bytes: file.size, heights, priority }),
    signal,
  });
  const completed = new Set(session.uploaded);
  onProgress(completed.size, session.partCount);

  for (let part = 1; part <= session.partCount; part++) {
    if (completed.has(part)) continue;
    const signed = await uploadJson(url + "/parts/" + part, { method: "POST", signal });
    const offset = (part - 1) * session.partSize;
    const result = await fetch(signed.url, {
      method: "PUT",
      body: file.slice(offset, offset + session.partSize, "application/octet-stream"),
      signal,
    });
    if (!result.ok) throw new Error("Part " + part + " could not upload. Resume to try the remaining parts.");
    completed.add(part);
    onProgress(completed.size, session.partCount);
  }

  return uploadJson(url + "/complete", { method: "POST", signal });
}
