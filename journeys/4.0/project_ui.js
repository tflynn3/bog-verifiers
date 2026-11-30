// Drive project controls by their visible labels and read the rendered results.
function projectLink(path, label) {
    return pointAt(items("a[href]").find(link => {
        const url = new URL(link.href);
        return url.origin === location.origin && url.pathname === path &&
            (!label || name(link).toLowerCase() === label.toLowerCase()) && visible(link);
    }));
}

function showMode(pattern) {
    const mode = matchingControl(pattern);
    if (mode && !mode.checked && mode.getAttribute("aria-selected") !== "true" &&
        mode.getAttribute("aria-pressed") !== "true") mode.click();
}

function rawSearch(start, end) {
    const contains = setField(/^contains(?:\s|$)/i, "sshd");
    if (!contains) {
        showMode(/^(?:search history|raw search|history)$/i);
        return null;
    }
    const root = contains.form || document;
    if (!projectField(root, /\b(?:start|from)\b/i, start) ||
        !projectField(root, /\b(?:end|to)\b/i, end)) return null;
    return pointAt(available(controlSelector, element => /^(?:search|search history)$/i.test(name(element)), root));
}

function projectField(root, pattern, value) {
    const field = available("input, textarea", element => !element.readOnly && pattern.test(name(element)), root);
    if (!field) return false;
    const entered = field.type === "datetime-local" ? value.replace(/Z$/, "") : value;
    if (field.value !== entered && `${field.value}:00` !== entered) {
        field.value = entered;
        field.dispatchEvent(new Event("input", {bubbles: true}));
        field.dispatchEvent(new Event("change", {bubbles: true}));
    }
    return field.value === entered || `${field.value}:00` === entered;
}

function projectEvents(start, end) {
    const select = available("select", element => [...element.options].some(option => option.value === "3002"));
    if (select && select.value !== "3002") {
        select.value = "3002";
        select.dispatchEvent(new Event("input", {bubbles: true}));
        select.dispatchEvent(new Event("change", {bubbles: true}));
    }
    if (!select && !setClass("Authentication")) {
        showMode(eventModes);
        return null;
    }
    const user = setField(/^(?:user(?:[ ._-]*name)?)(?:\s|$|\()/i, "ana");
    if (!user) return null;
    const root = user.form || document;
    if (!projectField(root, /\b(?:start|from)\b/i, start) ||
        !projectField(root, /\b(?:end|to)\b/i, end)) return null;
    return pointAt(available(controlSelector, element => searchAction.test(name(element)), root));
}

function inspected(raw) {
    const selected = items("body *").filter(element => visible(element) &&
        (element.textContent === raw || element.matches("textarea[readonly]") && element.value === raw));
    for (const line of selected) {
        for (let scope = line.parentElement; scope && !scope.matches("body, main"); scope = scope.parentElement) {
            const values = text(scope).split(raw).join("");
            if (/\bclass[ _-]*uid["']?\s*[:=]?\s*["']?3002\b/i.test(values)) return true;
        }
    }
    return false;
}

function logTable() {
    const entries = items('tbody tr, [role="row"]').filter(element => visible(element) &&
        !!element.querySelector('td, [role="cell"], [role="gridcell"]') &&
        !/^(?:no (?:results|rows)|waiting for (?:logs|rows|events))[.!…]*$/i.test(text(element).trim()));
    return entries.flatMap(element => {
        const parsed = renderedRows(element);
        return parsed.length ? parsed : [[null, text(element)]];
    });
}

function trackTail(expected) {
    if (!visibleText("Live") || logTable().length) return false;
    const wanted = JSON.stringify(expected);
    const track = {rows: [], unexpected: null};
    const inspect = () => {
        track.rows = logTable();
        if (track.rows.length && JSON.stringify(track.rows) !== wanted) track.unexpected = track.rows;
    };
    const observer = new MutationObserver(inspect);
    observer.observe(document.body, {subtree: true, childList: true, characterData: true, attributes: true});
    window.projectTailEvidence = track;
    return true;
}

function timelineSearch(path, filters) {
    const form = items("form").find(form => form.method === "get" &&
        new URL(form.action).origin === location.origin && new URL(form.action).pathname === path &&
        Object.keys(filters).every(key => form.elements.namedItem(key)));
    if (!form) return null;
    for (const [key, value] of Object.entries(filters)) {
        const field = form.elements.namedItem(key);
        if (!visible(field) || !enabled(field) || field.readOnly) return null;
        const entered = field.type === "datetime-local" ? value.replace(/Z$/, "") : value;
        if (field.value !== entered && `${field.value}:00` !== entered) {
            field.value = entered;
            field.dispatchEvent(new Event("input", {bubbles: true}));
            field.dispatchEvent(new Event("change", {bubbles: true}));
        }
        if (field.value !== entered && `${field.value}:00` !== entered) return null;
    }
    return pointAt([...form.elements].find(element => element.type === "submit" && visible(element) &&
        enabled(element) && (!element.hasAttribute("formmethod") || element.formMethod === "get")));
}

function timelineEvidence() {
    if (document.readyState === "loading" || !document.body) return null;
    const body = document.body.cloneNode(true);
    const copies = items("*", body);
    items("body *").forEach((element, index) => {
        if (!visible(element) && !element.closest("details:not([open])") &&
            getComputedStyle(element).display !== "contents") {
            copies[index].setAttribute("data-verifier-invisible", "");
        }
    });
    return body.outerHTML;
}
