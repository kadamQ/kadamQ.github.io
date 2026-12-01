/* Teaching snapshots only: this script does not execute Spark or measure time. */
(function () {
  "use strict";

  const descriptions = {
    plan: "Plan selected. Cache is requested, but no cached partitions have been computed.",
    first: "First action selected. Count computes the cleaned dataset and attempts to retain its partitions; seven rows are counted.",
    reuse: "Reuse selected. Available cached partitions supply the next analysis; new aggregation and shuffle work can still be required.",
    release: "Unpersist selected. Retained blocks are released; a later action can recompute from the source."
  };

  document.querySelectorAll("[data-spark-cache-demo]").forEach(function (demo) {
    const controls = demo.querySelector("[data-cache-controls]");
    const buttons = Array.from(demo.querySelectorAll("[data-cache-state]"));
    const panels = Array.from(demo.querySelectorAll("[data-cache-panel]"));
    const status = demo.querySelector("[data-cache-status]");
    if (!controls || !buttons.length || !panels.length || !status) return;

    function select(state, announce) {
      if (!Object.prototype.hasOwnProperty.call(descriptions, state)) return;
      buttons.forEach(function (button) {
        button.setAttribute("aria-pressed", String(button.dataset.cacheState === state));
      });
      panels.forEach(function (panel) {
        panel.hidden = panel.dataset.cachePanel !== state;
      });
      if (announce) status.textContent = descriptions[state];
    }

    buttons.forEach(function (button) {
      button.addEventListener("click", function () {
        select(button.dataset.cacheState, true);
      });
    });
    select("plan", false);
    status.textContent = descriptions.plan;
    controls.hidden = false;
    controls.style.removeProperty("display");
  });
})();
