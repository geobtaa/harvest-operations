/* Runs the dashboard tasks, such as Triage and Reports, from the home page. */
document.querySelectorAll(".task").forEach((task) => {
  const button = task.querySelector("button");
  const status = task.querySelector(".run-status");
  const problem = task.querySelector(".task-error");

  function show(state, message) {
    status.dataset.state = state;
    status.textContent = message;
    button.disabled = state === "running";
  }

  button.addEventListener("click", async () => {
    show("running", "Running…");
    problem.hidden = true;
    let error = "";
    try {
      const response = await fetch(`/jobs/harvest-task-${task.dataset.task}/run`, {method: "POST"});
      const data = await response.json().catch(() => ({}));
      if (!response.ok) error = data.detail || "Something went wrong. Check the server log.";
    } catch {
      error = "The dashboard did not answer. Check that it is still running.";
    }
    const time = new Date().toLocaleTimeString([], {hour: "numeric", minute: "2-digit"});
    show(error ? "error" : "success", `${error ? "Failed" : "Completed"} at ${time}`);
    problem.textContent = error;
    problem.hidden = !error;
  });
});
