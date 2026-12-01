/* Shared navigation for the topic pages and stable legacy bookmarks. */
(function () {
  'use strict';
  const routesElement = document.getElementById('legacy-routes');
  if (routesElement) {
    const routes = JSON.parse(routesElement.textContent);
    function forwardBookmark() {
      let fragment;
      try { fragment = decodeURIComponent(window.location.hash.slice(1)); }
      catch (_) { return; }
      const target = routes[fragment];
      if (typeof target === 'string' && target.startsWith('/bigdata/')) {
        window.location.replace(target);
      }
    }
    forwardBookmark();
    window.addEventListener('hashchange', forwardBookmark);
  }
  const menu = document.querySelector('.course-menu');
  if (menu) {
    const mobile = window.matchMedia('(max-width: 800px)');
    function fitMenu() { menu.open = !mobile.matches; }
    fitMenu();
    mobile.addEventListener('change', fitMenu);
  }
})();
