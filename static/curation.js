/* Runs the data curation page for the source named in the page's address. */
const source = document.body.dataset.source;
const jobsEndpoint = `/jobs/curation/${source}/jobs`;
const yamlEndpoint = `/jobs/curation/${source}/yaml`;
const statusEndpoint = `/jobs/curation/${source}/status`;
const runEndpoint = `/jobs/curation/${source}/run-stream`;
let eventSource = null;
let stageFailed = false;
let stageFailureMessage = "";
let loadedYamlSha256 = "";
let loadedYamlJobId = "";
let yamlDirty = false;
let loadingYaml = false;
let pipelineValidated = false;
function selectedJobId() {
  return document.getElementById("job-select").value;
}

function setButtonsDisabled(disabled) {
  document.querySelectorAll("[data-stage-button], [data-config-control]").forEach((control) => {
    const validationLocked = control.hasAttribute("data-pipeline-button") && !pipelineValidated;
    control.disabled = disabled || validationLocked;
  });
}

function setPipelineAvailability(validated) {
  pipelineValidated = validated;
  const pipeline = document.getElementById("pipeline-tasks");
  const readiness = document.getElementById("pipeline-readiness");
  pipeline.dataset.locked = validated ? "false" : "true";
  readiness.dataset.ready = validated ? "true" : "false";
  readiness.textContent = validated
    ? "Job config validated — pipeline ready"
    : "Validate job settings to unlock";
  document.querySelectorAll("[data-pipeline-button]").forEach((button) => {
    button.disabled = !validated;
  });
}

function setEditorStatus(message, state = "idle") {
  const status = document.getElementById("editor-status");
  status.textContent = message;
  status.dataset.state = state;
}

function setConfigDirty(dirty) {
  document.getElementById("config-panel").dataset.dirty = dirty ? "true" : "false";
}

function markYamlDirty() {
  if (loadingYaml) return;
  yamlDirty = true;
  setConfigDirty(true);
  setPipelineAvailability(false);
  setEditorStatus("Unsaved changes", "idle");
}

function formattedStageDate(value) {
  if (!value) return "";
  const parsed = new Date(value);
  return Number.isNaN(parsed.getTime()) ? "" : ` — ${parsed.toLocaleDateString()}`;
}

function setStageVisual(stage, state, completedAt = "", failureMessage = "") {
  const card = document.querySelector(`[data-stage-card="${stage}"]`);
  const status = document.querySelector(`[data-stage-status="${stage}"]`);
  if (!card) return;
  card.dataset.status = state;
  const runButton = card.querySelector(".run-button");
  if (runButton) {
    const actionLabel = runButton.dataset.actionLabel
      || runButton.getAttribute("aria-label").replace(/^Run:\s*/, "");
    const actionVerb = state === "completed"
      ? "Rerun"
      : state === "failed"
        ? "Retry"
        : state === "running"
          ? "Running"
          : "Run";
    const actionIcon = state === "completed" || state === "failed"
      ? "rerun"
      : state === "running"
        ? "…"
        : "▶";
    runButton.dataset.actionLabel = actionLabel;
    runButton.setAttribute("aria-label", `${actionVerb}: ${actionLabel}`);
    runButton.title = `${actionVerb} ${actionLabel}`;
    const icon = runButton.querySelector(".play-icon");
    if (actionIcon === "rerun") {
      icon.innerHTML = '<svg viewBox="0 0 24 24" aria-hidden="true" focusable="false"><path d="M3 12a9 9 0 1 0 3-7.7L3 7"></path><path d="M3 2v5h5"></path></svg>';
    } else {
      icon.textContent = actionIcon;
    }
  }
  if (stage === "snapshot") {
    const snapshotButton = card.querySelector("[data-stage-button]");
    if (state === "completed") {
      snapshotButton.textContent = `Save again${formattedStageDate(completedAt)}`;
    } else if (state === "running") {
      snapshotButton.textContent = "Saving…";
    } else if (state === "failed") {
      snapshotButton.textContent = "Retry save";
    } else {
      snapshotButton.textContent = "Save run record";
    }
  }
  if (status) {
    status.removeAttribute("title");
    status.textContent = state === "completed"
      ? "Validated"
      : state === "running"
        ? "Validating"
        : state === "failed"
          ? "Failed"
          : "Required";
    if (state === "failed" && failureMessage) status.title = failureMessage;
  }
  if (stage === "validate") {
    const button = document.querySelector("[data-validation-button]");
    if (button) {
      button.textContent = state === "running"
        ? "Validating…"
        : state === "completed"
          ? "Validate again"
          : "Validate job";
    }
  }
}

function updateStageIndicators(manifest) {
  const stages = manifest && manifest.stages ? manifest.stages : {};
  const metadataCompleted = stages.metadata && stages.metadata.status === "completed";
  const stageNames = [
    "validate",
    "metadata",
    "download",
    "enrich",
    "dictionaries",
    "embed",
    "thumbnails",
    "derivatives",
    "zip",
    "snapshot",
  ];
  stageNames.forEach((stage) => {
    let stageValue = stages[stage];
    if (stage === "validate" && !stageValue && metadataCompleted) {
      stageValue = stages.metadata;
    }
    const completed = stageValue && stageValue.status === "completed";
    setStageVisual(stage, completed ? "completed" : "pending", stageValue && stageValue.completed_at);
  });

  const review = manifest && manifest.manual_review ? manifest.manual_review : {};
  setStageVisual(
    "review",
    review.status === "confirmed" ? "completed" : "pending",
    review.confirmed_at
  );

  const validationCompleted = Boolean(
    (stages.validate && stages.validate.status === "completed") || metadataCompleted
  );
  setPipelineAvailability(validationCompleted);
}

async function loadJobs(preferredJobId = "") {
  const select = document.getElementById("job-select");
  const previousValue = select.value;
  setPipelineAvailability(false);
  select.disabled = true;
  select.innerHTML = "<option>Loading jobs...</option>";
  try {
    const response = await fetch(jobsEndpoint);
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "Could not load curation jobs.");
    select.innerHTML = "";
    data.jobs.forEach((job) => {
      const option = document.createElement("option");
      option.value = job.id;
      option.textContent = `${job.label} (${job.record_count} records)`;
      if (job.error) option.textContent += " - configuration error";
      select.appendChild(option);
    });
    if (!data.jobs.length) {
      setPipelineAvailability(false);
      select.innerHTML = "<option value=''>No runnable YAML jobs found</option>";
      document.getElementById("yaml-editor").value = "";
      document.getElementById("yaml-editor").disabled = true;
      setEditorStatus("No editable job selected", "idle");
      document.getElementById("config-file-label").textContent = "No job selected";
      return;
    }
    const desiredJobId = preferredJobId || previousValue;
    if (data.jobs.some((job) => job.id === desiredJobId)) select.value = desiredJobId;
    select.disabled = false;
    await Promise.all([loadStatus(), loadYaml()]);
  } catch (error) {
    select.innerHTML = "<option value=''>Could not load jobs</option>";
    setEditorStatus(error.message, "error");
  }
}

async function changeSelectedJob() {
  const select = document.getElementById("job-select");
  if (yamlDirty && !window.confirm("Discard the unsaved YAML changes and load another job?")) {
    select.value = loadedYamlJobId;
    return;
  }
  yamlDirty = false;
  setConfigDirty(false);
  setPipelineAvailability(false);
  await Promise.all([loadStatus(), loadYaml()]);
}

async function loadYaml() {
  const jobId = selectedJobId();
  const editor = document.getElementById("yaml-editor");
  if (!jobId) return;
  loadedYamlSha256 = "";
  setEditorStatus("Loading YAML...", "idle");
  editor.disabled = true;
  try {
    const response = await fetch(`${yamlEndpoint}?job_id=${encodeURIComponent(jobId)}`);
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "Could not load job YAML.");
    loadingYaml = true;
    editor.value = data.content;
    loadedYamlSha256 = data.sha256;
    loadedYamlJobId = data.job_id;
    yamlDirty = false;
    setConfigDirty(false);
    loadingYaml = false;
    editor.disabled = false;
    document.getElementById("config-file-label").textContent = `${data.job_id}.yaml`;
    setEditorStatus("Configuration loaded", "success");
  } catch (error) {
    loadingYaml = false;
    editor.value = "";
    setEditorStatus(error.message, "error");
  }
}

async function reloadYaml() {
  if (yamlDirty && !window.confirm("Discard the unsaved YAML changes and reload from disk?")) {
    return;
  }
  yamlDirty = false;
  setConfigDirty(false);
  await loadYaml();
}

async function createJob() {
  const input = document.getElementById("new-job-id");
  const jobId = input.value.trim();
  document.getElementById("config-panel").open = true;
  if (!jobId) {
    setEditorStatus("Enter a new job ID first.", "error");
    input.focus();
    return;
  }
  if (yamlDirty) {
    setEditorStatus("Save or reload the current YAML before creating another job.", "error");
    return;
  }
  setEditorStatus(`Creating ${jobId}.yaml...`, "idle");
  try {
    const response = await fetch(jobsEndpoint, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ job_id: jobId }),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "Could not create the YAML job.");
    input.value = "";
    yamlDirty = false;
    setConfigDirty(false);
    await loadJobs(data.job.id);
    setEditorStatus("New configuration created. Complete the placeholders, then save.", "success");
  } catch (error) {
    setEditorStatus(error.message, "error");
  }
}

async function saveYaml() {
  const jobId = selectedJobId();
  const editor = document.getElementById("yaml-editor");
  if (!jobId || !loadedYamlSha256) return;
  setEditorStatus(`Saving ${jobId}.yaml...`, "idle");
  try {
    const response = await fetch(yamlEndpoint, {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        job_id: jobId,
        content: editor.value,
        expected_sha256: loadedYamlSha256,
      }),
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "Could not save the YAML job.");
    loadedYamlSha256 = data.sha256;
    loadedYamlJobId = data.job.id;
    yamlDirty = false;
    setConfigDirty(false);
    const selectedOption = document.getElementById("job-select").selectedOptions[0];
    if (selectedOption) {
      selectedOption.textContent = `${data.job.label} (${data.job.record_count} records)`;
    }
    setEditorStatus("Configuration saved", "success");
    await loadStatus();
  } catch (error) {
    setEditorStatus(error.message, "error");
  }
}

async function loadStatus() {
  const jobId = selectedJobId();
  if (!jobId) return;
  setPipelineAvailability(false);
  try {
    const response = await fetch(`${statusEndpoint}?job_id=${encodeURIComponent(jobId)}`);
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "Could not load job status.");
    const manifest = data.manifest;
    const currentManifest = data.configuration_current ? manifest : null;
    updateStageIndicators(currentManifest);
  } catch (error) {
    setEditorStatus(error.message, "error");
  }
}

function confirmReview() {
  const jobId = selectedJobId();
  if (!jobId) return;
  const confirmed = window.confirm(
    "Have you opened, manually reviewed, and saved the generated metadata.csv for this job?"
  );
  if (confirmed) runStage("review", true);
}

function runStage(stage, confirm = false) {
  const jobId = selectedJobId();
  if (!jobId) return;
  if (stage !== "validate" && !pipelineValidated) {
    document.getElementById("config-panel").open = true;
    setEditorStatus("Validate the saved configuration before starting Step 1.", "error");
    document.querySelector("[data-validation-button]").focus();
    return;
  }
  if (yamlDirty) {
    setEditorStatus("Save the YAML changes before running a pipeline task.", "error");
    document.getElementById("yaml-editor").focus();
    return;
  }
  if (eventSource) eventSource.close();

  const params = new URLSearchParams({ job_id: jobId, stage });
  if (confirm) params.set("confirm", "true");

  const output = document.getElementById("stream-output");
  const status = document.getElementById("run-status");
  document.getElementById("activity-log").open = true;
  output.textContent = `Connecting to ${stage} for ${jobId}...\n`;
  status.textContent = `Running ${stage}`;
  status.dataset.state = "running";
  stageFailed = false;
  stageFailureMessage = "";
  setStageVisual(stage, "running");
  setButtonsDisabled(true);
  eventSource = new EventSource(`${runEndpoint}?${params.toString()}`);

  eventSource.onmessage = function (event) {
    if (event.data === "DONE") {
      status.textContent = stageFailed ? `${stage} failed` : `${stage} complete`;
      status.dataset.state = stageFailed ? "error" : "success";
      setButtonsDisabled(false);
      eventSource.close();
      eventSource = null;
      if (stageFailed) {
        loadStatus().finally(() => {
          setStageVisual(stage, "failed", "", stageFailureMessage);
        });
      } else {
        loadStatus();
      }
      return;
    }
    if (event.data.startsWith("PIPELINE_FAILED:")) {
      stageFailed = true;
      stageFailureMessage = event.data.replace("PIPELINE_FAILED:", "").trim();
      setStageVisual(stage, "failed", "", stageFailureMessage);
    }
    output.textContent += `${event.data}\n`;
    output.scrollTop = output.scrollHeight;
  };

  eventSource.onerror = function () {
    output.textContent += "The stream closed before the pipeline reported completion. Check the server log.\n";
    status.textContent = `${stage} stopped`;
    status.dataset.state = "error";
    setStageVisual(stage, "failed");
    setButtonsDisabled(false);
    eventSource.close();
    eventSource = null;
    const streamFailure = `${stage} stream closed before completion`;
    loadStatus().finally(() => setStageVisual(stage, "failed", "", streamFailure));
  };
}

document.getElementById("yaml-editor").addEventListener("keydown", function (event) {
  if (event.key !== "Tab") return;
  event.preventDefault();
  const start = this.selectionStart;
  const end = this.selectionEnd;
  this.setRangeText("  ", start, end, "end");
  markYamlDirty();
});

document.addEventListener("keydown", function (event) {
  if (!(event.ctrlKey || event.metaKey) || event.key.toLowerCase() !== "s") return;
  if (!document.getElementById("config-panel").open || !yamlDirty) return;
  event.preventDefault();
  saveYaml();
});

window.addEventListener("beforeunload", function (event) {
  if (!yamlDirty) return;
  event.preventDefault();
  event.returnValue = "";
});

loadJobs();
