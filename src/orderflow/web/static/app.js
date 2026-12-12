// OrderFlow front end: theme toggle, toasts, and the live event timeline with the flow animation.
(function () {
  "use strict";

  // --- theme ------------------------------------------------------------------------------
  document.addEventListener("click", function (event) {
    var button = event.target.closest("[data-theme-toggle]");
    if (!button) return;
    var dark = !document.documentElement.classList.contains("dark");
    document.documentElement.classList.toggle("dark", dark);
    try { localStorage.setItem("theme", dark ? "dark" : "light"); } catch (e) { /* ignore */ }
  });

  // --- toasts (HTMX inserts them into #toasts) --------------------------------------------
  document.addEventListener("htmx:afterSwap", function (event) {
    if (event.target.id !== "toasts") return;
    event.target.querySelectorAll("[data-toast]:not([data-armed])").forEach(function (toast) {
      toast.setAttribute("data-armed", "1");
      setTimeout(function () { toast.remove(); }, 3500);
    });
  });

  var reduceMotion = window.matchMedia("(prefers-reduced-motion: reduce)").matches;

  // --- flow diagram -----------------------------------------------------------------------
  function Flow(svg) {
    this.svg = svg;
    this.dots = svg.querySelector(".dots");
    this.edges = {};
    var self = this;
    svg.querySelectorAll("[data-edge]").forEach(function (path) {
      self.edges[path.getAttribute("data-edge")] = path;
    });
  }

  Flow.prototype.node = function (name) {
    return this.svg.querySelector('[data-node="' + name + '"]');
  };

  Flow.prototype.flash = function (name, state, badge) {
    var node = this.node(name);
    if (!node) return;
    node.classList.remove("is-active", "is-ok", "is-warn", "is-error", "is-dup");
    void node.getBoundingClientRect(); // restart the CSS animation
    node.classList.add("is-active");
    if (state) node.classList.add(state);
    var label = node.querySelector("[data-badge]");
    if (label && badge !== undefined) label.textContent = badge;
    clearTimeout(node._timer);
    node._timer = setTimeout(function () {
      node.classList.remove("is-active", state || "is-active");
    }, 1600);
  };

  // Move a dot along an edge; `toBroker` picks the direction. Resolves when it arrives.
  Flow.prototype.travel = function (service, toBroker, color, duration) {
    var path = this.edges[service];
    if (!path || reduceMotion) return Promise.resolve();
    var inward = path.getAttribute("data-dir") === "in"; // the path is drawn towards the broker
    var forward = inward ? toBroker : !toBroker;
    var length = path.getTotalLength();
    var dot = document.createElementNS("http://www.w3.org/2000/svg", "circle");
    dot.setAttribute("r", "7");
    dot.setAttribute("class", "dot");
    dot.style.fill = color;
    dot.style.setProperty("--c", color);
    this.dots.appendChild(dot);
    return new Promise(function (resolve) {
      var start = null;
      function step(ts) {
        if (start === null) start = ts;
        var p = Math.min(1, (ts - start) / duration);
        var eased = p < 0.5 ? 2 * p * p : 1 - Math.pow(-2 * p + 2, 2) / 2;
        var point = path.getPointAtLength(length * (forward ? eased : 1 - eased));
        dot.setAttribute("cx", point.x);
        dot.setAttribute("cy", point.y);
        if (p < 1) requestAnimationFrame(step);
        else { dot.remove(); resolve(); }
      }
      requestAnimationFrame(step);
    });
  };

  function svcColor(service) {
    return getComputedStyle(document.documentElement).getPropertyValue("--svc-" + service).trim() || "#7c3aed";
  }

  // Animate one timeline item on the diagram.
  Flow.prototype.play = function (item, speed) {
    var self = this;
    var d = 650 / (speed || 1);
    var color = svcColor(item.service);
    switch (item.kind) {
      case "published":
        self.flash(item.service, null);
        var copies = (item.data && item.data.copies) || 1;
        return self.travel(item.service, true, color, d).then(function () {
          self.flash("broker", copies > 1 ? "is-dup" : null, copies > 1 ? "×2" : "");
          return Promise.all((item.consumers || []).map(function (c) {
            return self.travel(c, false, color, d);
          }));
        });
      case "processed":
        self.flash(item.service, "is-ok", "✓");
        return Promise.resolve();
      case "duplicate_ignored":
        self.flash(item.service, "is-dup", "duplikat");
        return Promise.resolve();
      case "retry_scheduled":
        self.flash(item.service, "is-warn", "↻ " + (item.data.attempt || ""));
        return self.travel(item.service, true, "#f59e0b", d).then(function () {
          self.flash("dlq", "is-warn");
          return self.travel("dlq", false, "#f59e0b", d * 0.7);
        });
      case "dead_lettered":
        self.flash(item.service, "is-error", "DLQ");
        return self.travel(item.service, true, "#ef4444", d).then(function () {
          return self.travel("dlq", false, "#ef4444", d * 0.7);
        }).then(function () {
          self.flash("dlq", "is-error");
          var label = self.svg.querySelector("[data-dlq-count]");
          if (label) label.textContent = "wiadomość w DLQ";
        });
      case "publish_failed":
        self.flash(item.service, "is-warn", "outbox");
        self.flash("broker", "is-error", "✕");
        return Promise.resolve();
      default:
        self.flash(item.service, null);
        return Promise.resolve();
    }
  };

  // --- timeline ---------------------------------------------------------------------------
  var ICONS = {
    published: "↑", processed: "✓", duplicate_ignored: "⧉", retry_scheduled: "↻",
    dead_lettered: "✕", publish_failed: "!", note: "•"
  };

  function el(tag, cls, text) {
    var node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function describe(item) {
    var d = item.data || {};
    switch (item.kind) {
      case "published":
        var extra = d.waited_ms > 1500 ? " · czekało w outboxie " + (d.waited_ms / 1000).toFixed(1) + " s" : "";
        return "opublikowano " + item.event_type + (d.copies > 1 ? " · DWA RAZY (demo)" : "") + extra;
      case "processed":
        return "przetworzono " + item.event_type + (d.ms !== undefined ? " · " + d.ms + " ms" : "") +
          (d.attempt ? " · próba " + (d.attempt + 1) : "");
      case "duplicate_ignored":
        return "duplikat " + item.event_type + " pominięty (processed_events)";
      case "retry_scheduled":
        return "ponowienie " + d.attempt + "/" + d.max_attempts + " za " + (d.delay_ms / 1000) + " s · " + item.message;
      case "dead_lettered":
        return "przeniesiono do DLQ · " + item.message;
      case "publish_failed":
        return "broker niedostępny, zdarzenie czeka w outboxie · " + item.message;
      default:
        return item.message;
    }
  }

  function Timeline(list, options) {
    this.list = list;
    this.global = options.global;
    this.count = options.count;
    this.first = null;
    this.n = 0;
    this.max = options.global ? 60 : 500;
  }

  Timeline.prototype.add = function (item, animate) {
    var empty = this.list.querySelector("[data-empty]");
    if (empty) empty.remove();
    if (this.first === null) this.first = item.t;
    var li = el("li", "flex items-start gap-3 rounded-xl px-2 py-1.5 hover:bg-slate-50 dark:hover:bg-slate-800/50" + (animate ? " tl-item" : ""));
    li.appendChild(el("span", "tl-icon k-" + item.kind, ICONS[item.kind] || "•"));
    var body = el("div", "min-w-0 flex-1");
    var head = el("div", "flex flex-wrap items-center gap-x-2 gap-y-0.5");
    head.appendChild(el("span", "svc svc-" + item.service + " rounded-md px-1.5 py-0.5 font-mono text-[11px] font-semibold", item.service));
    if (item.label && (item.kind === "published" || item.kind === "processed")) {
      head.appendChild(el("span", "text-sm font-semibold", item.label));
    } else {
      head.appendChild(el("span", "text-sm font-semibold", item.kind_label));
    }
    if (this.global && item.correlation_id) {
      head.appendChild(el("span", "font-mono text-[11px] text-slate-400", "#" + item.correlation_id.slice(0, 8)));
    }
    var when = this.global
      ? new Date(item.t).toLocaleTimeString("pl-PL")
      : "+" + ((item.t - this.first) / 1000).toFixed(2) + " s";
    head.appendChild(el("span", "ml-auto font-mono text-[11px] text-slate-400 tabular-nums", when));
    body.appendChild(head);
    body.appendChild(el("p", "mt-0.5 truncate text-xs text-slate-500 dark:text-slate-400", describe(item)));
    body.lastChild.title = describe(item);
    li.appendChild(body);
    this.list.appendChild(li);
    this.n += 1;
    while (this.list.children.length > this.max) this.list.firstElementChild.remove();
    if (this.count) this.count.textContent = this.n + (this.n === 1 ? " wpis" : " wpisów");
    if (this.global) this.list.scrollTop = this.list.scrollHeight;
  };

  // Play animations one after another, at least `gap` ms apart, so fast bursts stay readable.
  function Scheduler(flow) {
    this.flow = flow;
    this.next = 0;
  }
  Scheduler.prototype.push = function (item, gap) {
    var self = this;
    var now = performance.now();
    var at = Math.max(now, this.next);
    this.next = at + (gap || 280);
    setTimeout(function () { self.flow.play(item, 1); }, at - now);
  };

  // --- live connection --------------------------------------------------------------------
  function setConn(root, state) {
    var dot = root.querySelector("[data-conn-dot]");
    var label = root.querySelector("[data-conn-label]");
    if (!dot || !label) return;
    var map = {
      open: ["bg-emerald-500", "na żywo"],
      error: ["bg-amber-500", "ponowne łączenie…"],
      wait: ["bg-slate-400", "łączenie…"]
    };
    dot.className = "h-2 w-2 rounded-full " + map[state][0];
    label.textContent = map[state][1];
  }

  function start(root) {
    var svg = root.querySelector("svg.flow");
    var flow = svg ? new Flow(svg) : null;
    var scheduler = flow ? new Scheduler(flow) : null;
    var list = root.querySelector("[data-timeline]");
    var timeline = new Timeline(list, {
      global: list.hasAttribute("data-global"),
      count: root.querySelector("[data-count]")
    });
    var history = [];
    var seen = {};
    var stats = {};

    function bump(kind) {
      stats[kind] = (stats[kind] || 0) + 1;
      var out = root.querySelector('[data-stat="' + kind + '"]');
      if (out) out.textContent = stats[kind];
    }

    var source = new EventSource(root.getAttribute("data-stream"));
    source.addEventListener("open", function () { setConn(root, "open"); });
    source.addEventListener("error", function () { setConn(root, "error"); });
    source.addEventListener("trace", function (message) {
      var item = JSON.parse(message.data);
      if (seen[item.id]) return; // reconnects replay the history
      seen[item.id] = true;
      history.push(item);
      bump(item.kind);
      timeline.add(item, !item.history);
      if (!item.history && scheduler) scheduler.push(item);
      if (!item.history && (item.final || item.service === "orders" || item.kind === "published")) {
        document.body.dispatchEvent(new CustomEvent("order-update"));
      }
    });

    var replay = root.querySelector("[data-replay]");
    if (replay && flow) {
      replay.addEventListener("click", function () {
        if (!history.length) return;
        var base = history[0].t;
        var last = 0;
        var offset = 0;
        history.forEach(function (item) {
          // Real timing, but long waits (outbox, retries) are shortened to keep the replay brisk.
          var gap = Math.min(item.t - base - last, 1200);
          offset += Math.max(gap, 260);
          last = item.t - base;
          setTimeout(function () { flow.play(item, 1); }, offset);
        });
      });
    }
  }

  document.addEventListener("DOMContentLoaded", function () {
    var root = document.querySelector("[data-order-page], [data-live-page]");
    if (root) start(root);
  });
})();
