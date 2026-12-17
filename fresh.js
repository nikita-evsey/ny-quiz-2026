// Страница сама обновляется, когда выходит новая версия. Ответы и счёт сохранены, поэтому перезагрузка безопасна.
(() => {
  const mine = document.querySelector('meta[name=v]').content;
  function check() {
    const s = document.createElement('script'); s.src = 'version.js?' + Date.now();
    s.onload = () => {
      s.remove(); const v = window.LATEST, a = document.activeElement; if (!v || v === mine) return;
      if (a && /INPUT|TEXTAREA/.test(a.tagName) && a.value) return; // человек печатает: подождём
      const k = 'reload:' + v, n = +(sessionStorage.getItem(k) || 0); if (n >= 5) return;
      sessionStorage.setItem(k, n + 1); location.reload();
    };
    s.onerror = () => s.remove(); document.head.append(s);
  }
  setTimeout(check, 3000); setInterval(check, 20000);
})();
