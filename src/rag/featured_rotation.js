const storageKey = "culturelink.featured-rotation.v1";
const mountedVisits = new WeakMap();
let memory = {};

function loadHistory() {
    try {
        return JSON.parse(localStorage.getItem(storageKey) ?? "{}") ?? {};
    } catch {
        return memory;
    }
}

function saveHistory(history) {
    memory = history;
    try {
        localStorage.setItem(storageKey, JSON.stringify(history));
    } catch {
        // Keep the rotation for this browser tab when storage is unavailable.
    }
}

function choose({ candidates, count }) {
    const history = loadHistory();
    const available = new Set(candidates);
    let seen = new Set(
        Array.isArray(history.seen) ? history.seen.filter(key => available.has(key)) : []
    );
    let eligible = candidates.filter(key => !seen.has(key));
    if (!eligible.length) {
        seen = new Set();
        const last = new Set(Array.isArray(history.last) ? history.last : []);
        const fresh = candidates.filter(key => !last.has(key));
        eligible = fresh.length ? fresh : candidates;
    }

    const selected = [];
    while (eligible.length && selected.length < count) {
        const index = Math.floor(Math.random() * eligible.length);
        selected.push(eligible.splice(index, 1)[0]);
    }
    selected.forEach(key => seen.add(key));
    saveHistory({ seen: [...seen], last: selected });
    return selected;
}

export default function ({ data, parentElement, setStateValue }) {
    if (mountedVisits.get(parentElement) === data.visit) return;
    mountedVisits.set(parentElement, data.visit);

    const select = () => setStateValue("selection", {
        visit: data.visit,
        keys: choose(data),
    });

    if (navigator.locks) {
        navigator.locks.request(storageKey, select);
    } else {
        select();
    }
}
