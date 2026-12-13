async function uploadJson(url, options) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) {
    const error = new Error(data.error ?? "The upload could not continue.");
    error.status = response.status;
    throw error;
  }
  return data;
}

export async function uploadVideo(id, file, heights, priority, signal, onProgress) {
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
