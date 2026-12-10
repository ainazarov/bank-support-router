(() => {
  "use strict";
  const titles = [
    "Dispatch. Маршрутизация обращений в поддержку банка",
    "Как модель выбирает одну из восьми очередей",
    "Путь обращения от формы до предсказания",
    "Как связаны обращение, прогноз и проверка",
    "Модель обновляется во время обработки заявок",
    "Как dbt готовит данные для Grafana",
    "Как часто оператор принимает подсказку модели?",
    "Оператор исправляет ошибочный маршрут",
    "Сколько времени занимает маршрутизация?"
  ];
  const slide = document.getElementById("slide");
  const previous = document.getElementById("previous");
  const next = document.getElementById("next");
  const fullscreen = document.getElementById("fullscreen");
  let current;

  function show(index) {
    current = Math.min(titles.length, Math.max(1, Number.isInteger(index) ? index : 1));
    slide.src = "/presentation/pages/slide-" + current + ".webp";
    slide.alt = titles[current - 1];
    document.title = titles[current - 1] + " · Dispatch";
    document.getElementById("position").textContent = current + " / " + titles.length;
    previous.disabled = current === 1;
    next.disabled = current === titles.length;
    const url = new URL(location.href);
    url.searchParams.set("page", current);
    history.replaceState(null, "", url);
  }
  async function toggleFullscreen() {
    try {
      if (document.fullscreenElement) await document.exitFullscreen();
      else await document.documentElement.requestFullscreen();
    } catch {
      fullscreen.title = "Use your browser’s fullscreen command";
    }
  }
  fullscreen.hidden = !document.fullscreenEnabled;
  document.addEventListener("fullscreenchange", () => {
    fullscreen.textContent = document.fullscreenElement ? "Exit fullscreen" : "Fullscreen";
  });
  previous.addEventListener("click", () => show(current - 1));
  next.addEventListener("click", () => show(current + 1));
  fullscreen.addEventListener("click", toggleFullscreen);
  document.addEventListener("keydown", (e) => {
    if (e.altKey || e.ctrlKey || e.metaKey || e.shiftKey) return;
    switch (e.key) {
      case "ArrowLeft": case "PageUp": show(current - 1); break;
      case "ArrowRight": case "PageDown": show(current + 1); break;
      case "Home": show(1); break;
      case "End": show(titles.length); break;
      case "f": case "F": if (!fullscreen.hidden) toggleFullscreen(); break;
      default: return;
    }
    e.preventDefault();
  });
  show(Number(new URL(location.href).searchParams.get("page")));
})();
