/* The form on the Edit Collection Cycles page. */
const saved = JSON.parse(document.querySelector("#cycle-data").textContent);
const form = document.querySelector("#cycle-form");
const areas = document.querySelector("#areas");
const status = form.querySelector(".run-status");
const problem = form.querySelector(".task-error");
const preview = document.querySelector("#preview");
let unsaved = false;

function show(state, message, error = "") {
  status.dataset.state = state;
  status.textContent = message;
  problem.textContent = error;
  problem.hidden = !error;
}

function changed() {
  unsaved = true;
  show("idle", "Not saved yet");
}

function copyTemplate(kind) {
  return document.querySelector(`#${kind}-template`).content.firstElementChild.cloneNode(true);
}

/* The fields of a focus area, without the fields of the parts inside it. */
function ownFields(box) {
  return [...box.querySelectorAll("[data-field]")].filter(
    (field) => field.closest("[data-kind]") === box
  );
}

function fill(box, values) {
  ownFields(box).forEach((field) => { field.value = values[field.dataset.field] || ""; });
  showHeading(box);
}

function showHeading(box) {
  const title = ownFields(box).find((field) => field.dataset.field === "title").value.trim();
  box.querySelector("[data-heading]").textContent =
    title || (box.dataset.kind === "area" ? "New focus area" : "New part");
}

function addItem(box, text = "", after = null) {
  const item = copyTemplate("item");
  const done = text.startsWith(saved.done_mark);
  item.querySelector("[type=checkbox]").checked = done;
  item.querySelector("[type=text]").value = done ? text.slice(saved.done_mark.length) : text;
  if (after) after.after(item);
  else box.querySelector("[data-list=items]").append(item);
  return item;
}

function addBox(kind, list, values = {}) {
  const box = copyTemplate(kind);
  fill(box, values);
  (values.items || []).forEach((text) => addItem(box, text));
  (values.workstreams || []).forEach((part) => {
    addBox("part", box.querySelector("[data-list=parts]"), part);
  });
  list.append(box);
  return box;
}

function read(box) {
  const values = {};
  ownFields(box).forEach((field) => { values[field.dataset.field] = field.value; });
  values.items = [...box.querySelector("[data-list=items]").children]
    .filter((item) => item.querySelector("[type=text]").value.trim())
    .map((item) => {
      const done = item.querySelector("[type=checkbox]").checked;
      return (done ? saved.done_mark : "") + item.querySelector("[type=text]").value.trim();
    });
  const parts = box.querySelector("[data-list=parts]");
  if (parts) values.workstreams = [...parts.children].map(read);
  return values;
}

function readCycle() {
  const cycle = {focus_areas: [...areas.children].map(read)};
  form.querySelectorAll("[data-field]").forEach((field) => {
    if (!field.closest("[data-kind]")) cycle[field.dataset.field] = field.value;
  });
  return cycle;
}

form.addEventListener("input", (event) => {
  const box = event.target.closest("[data-kind=area], [data-kind=part]");
  if (box && event.target.dataset.field === "title") showHeading(box);
  changed();
});

form.addEventListener("click", (event) => {
  const button = event.target.closest("button[type=button]");
  if (!button) return;
  const box = button.closest("[data-kind]");
  const {add, move, carry} = button.dataset;
  if (add === "item") addItem(box).querySelector("[type=text]").focus();
  if (add === "part") {
    addBox("part", box.querySelector("[data-list=parts]")).querySelector("input").focus();
  }
  if (add === "area") addBox("area", areas).querySelector("input").focus();
  if (carry) {
    addBox("area", areas, saved.unfinished[carry]);
    button.disabled = true;
    button.textContent = "Copied";
  }
  if (move === "up" && box.previousElementSibling) box.previousElementSibling.before(box);
  if (move === "down" && box.nextElementSibling) box.nextElementSibling.after(box);
  if (move) button.focus();
  if ("remove" in button.dataset) {
    const name = box.querySelector("[data-heading]")?.textContent;
    if (name && !confirm(`Remove "${name}"?`)) return;
    box.remove();
  }
  changed();
});

/* Enter starts another item instead of saving the form. */
form.addEventListener("keydown", (event) => {
  if (event.key !== "Enter" || !event.target.matches("input, select")) return;
  event.preventDefault();
  const item = event.target.closest("[data-kind=item]");
  if (!item || event.isComposing) return;
  addItem(null, "", item).querySelector("[type=text]").focus();
  changed();
});

form.addEventListener("submit", async (event) => {
  event.preventDefault();
  const button = form.querySelector("[type=submit]");
  const isNew = !saved.original_start;
  button.disabled = true;
  unsaved = false;
  show("running", "Saving…");
  try {
    const response = await fetch("/collection-cycles", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({
        cycle: readCycle(),
        original_start: saved.original_start,
        version: saved.version,
      }),
    });
    const data = await response.json().catch(() => ({}));
    if (response.ok) {
      saved.original_start = data.start;
      saved.version = data.version;
      preview.href = `/collection-priorities?cycle=${data.start}`;
      preview.hidden = false;
      history.replaceState(null, "", `/collection-cycles?cycle=${data.start}`);
      if (isNew && !unsaved) location.reload();
      else if (!unsaved) show("success", "Saved");
    } else {
      unsaved = true;
      const detail = typeof data.detail === "string" ? data.detail : "";
      show("error", "Not saved", detail || "Something went wrong. Check the server log.");
    }
  } catch {
    unsaved = true;
    show("error", "Not saved", "The dashboard did not answer. Check that it is still running.");
  }
  button.disabled = false;
});

window.addEventListener("beforeunload", (event) => {
  if (unsaved) event.preventDefault();
});

form.querySelectorAll("[data-field]").forEach((field) => {
  field.value = saved.cycle[field.dataset.field] || "";
});
saved.cycle.focus_areas.forEach((area) => addBox("area", areas, area));
