// Browser actions use the public navigation, GET form and rendered control labels.
function pointAt(element) {
    if (!element || !visible(element) || !enabled(element)) return null;
    element.scrollIntoView({block: "nearest", inline: "nearest"});
    const rect = element.getBoundingClientRect();
    const x = (Math.max(rect.left, 0) + Math.min(rect.right, innerWidth)) / 2;
    const y = (Math.max(rect.top, 0) + Math.min(rect.bottom, innerHeight)) / 2;
    return element.contains(document.elementFromPoint(x, y)) ? {x, y} : null;
}

function navigation() {
    if (document.readyState === "loading" || !document.body) return null;
    return {url: location.href, http: performance.getEntriesByType("navigation")[0]?.responseStatus,
            document: performance.timeOrigin};
}

function bodyElements() {
    return [document.body, ...items("body *")];
}

function timelineSnapshot() {
    const state = navigation();
    if (!state) return null;
    const clone = document.body.cloneNode(true);
    const copies = [clone, ...items("*", clone)];
    bodyElements().forEach((element, index) => {
        // Hidden templates, closed details and scripted payloads are not rendered results.
        const shown = element.checkVisibility({checkOpacity: true, checkVisibilityCSS: true});
        if (!shown && getComputedStyle(element).display !== "contents") {
            copies[index].setAttribute("data-verifier-invisible", "");
        }
        copies[index].setAttribute("data-verifier-node", index);
    });
    const form = timelineForm();
    const filter = form ? Object.fromEntries(["start", "end", "key", "value"].map(field => {
        const control = form.elements.namedItem(field);
        return [field, control.type === "datetime-local" && control.value ?
            new Date(control.value + "Z").toISOString().replace(".000Z", "Z") : control.value];
    })) : null;
    return {...state, html: clone.outerHTML, filter};
}

function matchingControl(pattern) {
    return items(controlSelector + ', summary, input[type="checkbox"], label, [role="switch"]').find(element =>
        visible(element) && enabled(element) && (!element.matches("label") || element.control) &&
        pattern.test(name(element)));
}

function timelineForm() {
    return items("form").find(form =>
        form.method === "get" && new URL(form.action).pathname === "/timeline" &&
        ["start", "end", "key", "value"].every(field => form.elements.namedItem(field)));
}

function searchPoint(start, end, key, value) {
    const form = timelineForm();
    if (!form) return null;
    for (const [field, wanted] of Object.entries({start, end, key, value})) {
        const input = form.elements.namedItem(field);
        if (!(input instanceof HTMLElement) || !visible(input) || !enabled(input) || input.readOnly) return null;
        const entered = input.type === "datetime-local" ? wanted.replace(/Z$/, "") : wanted;
        if (input.value !== entered) {
            input.value = entered;
            input.dispatchEvent(new Event("input", {bubbles: true}));
            input.dispatchEvent(new Event("change", {bubbles: true}));
        }
        if (input.value !== entered && `${input.value}:00` !== entered) return null;
    }
    return pointAt([...form.elements].find(element => element.type === "submit" && (!element.hasAttribute("formmethod") || element.formMethod === "get") &&
        visible(element) && enabled(element)));
}

function resultPoint(index) {
    const row = bodyElements()[index];
    if (!row) return null;
    const selector = controlSelector + ", summary";
    return pointAt(row.closest(selector) ?? items(selector, row).find(element => visible(element) && enabled(element)) ?? row);
}

function hostPoint(index, host) {
    const details = bodyElements()[index];
    if (!details) return null;
    const matchesHost = element => {
        if (element instanceof HTMLAnchorElement) {
            const target = new URL(element.href);
            if (target.pathname === "/timeline" && target.searchParams.get("key") === "host" &&
                target.searchParams.get("value") === host) return true;
        }
        const label = name(element);
        return label === host || label.toLowerCase().includes("host") &&
            label.split(/[^\w.-]+/).includes(host);
    };
    for (let scope = details; scope && !scope.matches("body, main"); scope = scope.parentElement) {
        const match = items(controlSelector, scope).find(element =>
            visible(element) && enabled(element) && matchesHost(element));
        if (match) return pointAt(match);
        if (scope.matches("tr, li, article, details, dialog, [role=row], [role=dialog]")) break;
    }
    return null;
}

function watchControl() {
    return matchingControl(/^(?:watch|watching|start watch(?:ing)?|stop watch(?:ing)?|pause watch(?:ing)?|resume watch(?:ing)?)$/i);
}

function watching() {
    return items("body *").some(element => visible(element) &&
        /^watching\b/i.test(text(element).trim()));
}

function paused() {
    const control = watchControl();
    if (!control) return false;
    const checkbox = control.matches("label") ? control.control : control;
    return /^(?:paused|stopped|resume watch(?:ing)?|start watch(?:ing)?)$/i.test(name(control)) ||
        (checkbox?.type === "checkbox" && !checkbox.checked) ||
        control.getAttribute("aria-checked") === "false" || control.getAttribute("aria-pressed") === "false" ||
        !watching() && /^watch$/i.test(name(control));
}
