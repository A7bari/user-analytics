// App bootstrap & analytics wiring for all pages.

(function () {
  // ---- 1) Initialize analytics (your client library) ----
  // NOTE: replace endpoint with your actual backend endpoint (e.g., '/collect' or full URL).
  TinyEventCollector.init({
    endpoint: 'http://localhost:8080/collect',
    siteId: 101,                    // must be > 0
    visitorId: getOrCreateVisitor(),// cookie/localStorage-based anonymous id
    recordingFlag: false,
    batchSize: 10,
    autoPageview: true,
    autoErrors: true,
    autoPerf: true,
  });

  // ---- 2) Nav clicks tracking ----
  document.addEventListener('click', (e) => {
    const a = e.target.closest('a[data-track="nav"]');
    if (!a) return;
    TinyEventCollector.trackEvent({
      category: 'nav',
      action: 'click',
      label: a.getAttribute('href'),
      value: 1,
      actionName: 'nav_click'
    });
  });

  // ---- 3) Expose helpers globally for inline handlers ----
  window.Analytics = {
    viewProduct: (id) => {
      TinyEventCollector.trackEvent({
        category: 'product',
        action: 'view',
        label: String(id),
        value: 1,
        actionName: 'view_product'
      });
    },
    addToCart: (id) => {
      TinyEventCollector.trackEvent({
        category: 'cart',
        action: 'add',
        label: String(id),
        value: 1,
        actionName: 'add_to_cart'
      });
      // (Optional) store in localStorage to simulate cart
      const cart = JSON.parse(localStorage.getItem('cart') || '[]');
      cart.push({ id, qty: 1 });
      localStorage.setItem('cart', JSON.stringify(cart));
      toast('Added to cart');
    },
    checkoutStart: () => {
      TinyEventCollector.trackEvent({
        category: 'checkout',
        action: 'start',
        label: 'begin_checkout',
        value: 1,
        actionName: 'checkout_start'
      });
      toast('Checkout started (demo)');
    },
    newsletterSignup: (email) => {
      TinyEventCollector.trackEvent({
        category: 'newsletter',
        action: 'signup',
        label: email.slice(0, 4) + '…', // don’t send PII; demo truncates
        value: 1,
        actionName: 'newsletter_signup'
      });
      toast('Thanks for subscribing!');
    },
    causeError: () => {
      // Deliberate error to show error capture working
      // This will be caught by window.onerror / unhandledrejection and sent automatically
      throw new Error('Demo error thrown by user');
    }
  };

  // ---- 4) Page-specific bootstraps ----
  const page = document.body.dataset.page;

  if (page === 'catalog') loadCatalog();
  if (page === 'product') loadProduct();

  // ---- Utilities ----
  function getOrCreateVisitor() {
    try {
      let id = localStorage.getItem('visitorId');
      if (!id) {
        id = 'anon_' + Math.random().toString(36).slice(2, 10);
        localStorage.setItem('visitorId', id);
      }
      return id;
    } catch {
      return 'anon_' + Math.random().toString(36).slice(2, 10);
    }
  }

  function toast(msg) {
    const el = document.createElement('div');
    el.textContent = msg;
    el.style.position = 'fixed';
    el.style.bottom = '16px';
    el.style.right = '16px';
    el.style.background = '#111827';
    el.style.border = '1px solid #1f2937';
    el.style.padding = '10px 12px';
    el.style.borderRadius = '10px';
    el.style.zIndex = '9999';
    document.body.appendChild(el);
    setTimeout(() => el.remove(), 1600);
  }

  async function fetchProducts() {
    const res = await fetch('/data/products.json', { cache: 'no-store' });
    return await res.json();
  }

  async function loadCatalog() {
    const listEl = document.getElementById('catalog');
    const products = await fetchProducts();

    listEl.innerHTML = products.map(p => `
      <article class="card">
        <img alt="${p.name}" src="${p.image}" />
        <div class="content">
          <h3>${p.name}</h3>
          <p class="price">$${p.price.toFixed(2)}</p>
          <p class="muted">${p.short}</p>
          <div style="display:flex; gap:8px; margin-top:10px;">
            <a data-track="nav" class="btn" href="product.html?id=${encodeURIComponent(p.id)}"
               onclick="Analytics.viewProduct('${p.id}')">View</a>
            <button class="btn secondary" onclick="Analytics.addToCart('${p.id}')">Add to cart</button>
          </div>
        </div>
      </article>
    `).join('');
  }

  async function loadProduct() {
    const params = new URLSearchParams(location.search);
    const id = params.get('id');
    const products = await fetchProducts();
    const p = products.find(x => String(x.id) === String(id)) || products[0];

    document.getElementById('p-title').textContent = p.name;
    document.getElementById('p-img').src = p.image;
    document.getElementById('p-price').textContent = `$${p.price.toFixed(2)}`;
    document.getElementById('p-desc').textContent = p.description;

    // Fire a view event explicitly (in addition to page_view)
    Analytics.viewProduct(p.id);
  }
})();
