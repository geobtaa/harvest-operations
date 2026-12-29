/* Runs the job behind each .run-form and shows its messages, status, and results. */
(() => {
  let running = 0;

  // Show or hide the options that depend on another choice, and leave hidden ones out.
  function updateOptions(form) {
    form.querySelectorAll("[data-show-when]").forEach((part) => {
      const [name, values] = part.dataset.showWhen.split("=");
      const choice = form.querySelector(`[name="${name}"], [data-choice="${name}"]`);
      const shown = values.split(",").includes(choice.value);
      part.hidden = !shown;
      const fields = part.matches("fieldset") ? [part] : part.querySelectorAll("input, select");
      fields.forEach((field) => { field.disabled = !shown; });
    });
  }

  function setStatus(form, state, message) {
    const status = form.querySelector(".run-status");
    status.dataset.state = state;
    status.textContent = message;
  }

  function addMessage(log, message) {
    const atEnd = log.scrollHeight - log.scrollTop - log.clientHeight < 40;
    const line = document.createElement("div");
    line.textContent = message || " ";
    if (message.startsWith("ERROR")) line.className = "log-error";
    log.append(line);
    if (atEnd) log.scrollTop = log.scrollHeight;
  }

  function showResults(form, result) {
    const container = form.querySelector(".run-results");
    if (!container) return;
    const heading = document.createElement("h3");
    heading.textContent = "Results";
    const counts = document.createElement("dl");
    counts.className = "result-counts";
    Object.entries(result.counts).forEach(([name, count]) => {
      const group = document.createElement("div");
      const term = document.createElement("dt");
      const value = document.createElement("dd");
      term.textContent = name;
      value.textContent = Number(count).toLocaleString();
      group.append(term, value);
      counts.append(group);
    });
    const files = document.createElement("ul");
    result.files.forEach(({label, path}) => {
      const item = document.createElement("li");
      item.append(`${label}: `);
      // Only these two folders can be opened from the page.
      const canOpen = /^(outputs|reports)\//.test(path);
      const name = document.createElement(canOpen ? "a" : "code");
      if (canOpen) name.href = "/" + path.split("/").map(encodeURIComponent).join("/");
      name.textContent = path;
      item.append(name);
      files.append(item);
    });
    container.replaceChildren(heading, counts, files);
    if (result.note) {
      const note = document.createElement("p");
      note.textContent = `Upload files were not built: ${result.note}`;
      container.append(note);
    }
    container.hidden = false;
  }

  async function readMessages(response, onMessage) {
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    while (true) {
      const {value, done} = await reader.read();
      buffer += decoder.decode(value, {stream: !done});
      const events = buffer.split("\n\n");
      buffer = events.pop();
      for (const event of events) {
        onMessage(event.split("\n").map((line) => line.replace(/^data: ?/, "")).join("\n"));
      }
      if (done) return;
    }
  }

  async function run(form) {
    const button = form.querySelector("button[type=submit]");
    const log = form.querySelector(".run-log");
    const results = form.querySelector(".run-results");
    // Read the options before the button changes, because disabled fields are skipped.
    const options = new URLSearchParams(new FormData(form)).toString();
    button.disabled = true;
    log.hidden = false;
    log.replaceChildren();
    if (results) results.hidden = true;
    setStatus(form, "running", "Running…");
    running += 1;
    form.dispatchEvent(new CustomEvent("run-started", {bubbles: true}));

    let finished = false;
    let failed = false;
    try {
      const response = await fetch(form.dataset.stream + (options ? `?${options}` : ""));
      if (!response.ok) {
        const problem = await response.json().catch(() => ({}));
        throw new Error(problem.detail || `The server answered with status ${response.status}.`);
      }
      await readMessages(response, (message) => {
        if (message === "DONE") {
          finished = true;
        } else if (message.startsWith("RESULT ")) {
          showResults(form, JSON.parse(message.slice(7)));
        } else {
          failed = failed || message.startsWith("ERROR");
          addMessage(log, message);
        }
      });
      if (!finished) throw new Error("The connection closed before the run finished. Check the output files.");
    } catch (error) {
      failed = true;
      addMessage(log, `ERROR: ${error.message}`);
    } finally {
      const time = new Date().toLocaleTimeString([], {hour: "numeric", minute: "2-digit"});
      setStatus(form, failed ? "error" : "success", `${failed ? "Failed" : "Completed"} at ${time}`);
      button.disabled = false;
      running -= 1;
      form.dispatchEvent(new CustomEvent("run-finished", {bubbles: true}));
    }
  }

  document.querySelectorAll(".run-form").forEach((form) => {
    form.addEventListener("change", () => updateOptions(form));
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      run(form);
    });
    updateOptions(form);
  });

  // Ask before closing or leaving the page, because that stops the run.
  window.addEventListener("beforeunload", (event) => {
    if (running) event.preventDefault();
  });
})();
