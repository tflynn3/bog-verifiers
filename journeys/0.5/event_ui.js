// Locate event search controls and read rendered content using public UI semantics.
const eventModes = /^(?:event search|search events|events|ocsf(?: events| search| event search)?|mapped events)$/i;
const searchAction = /^(?:search|search events|run (?:event )?search|query events|apply filters)$/i;
const eventControls = controlSelector + ', input[type="radio"], [role="radio"], [role="option"], [role="combobox"]';
const resultRegion = /^(?:(?:event|search|event search|ocsf) )?results\b/i;
const noResults = /^(?:no (?:(?:matching|mapped|ocsf) )*(?:events|results|matches)(?: (?:found|match.*|in .*|for .*))?|0 (?:events|results|matches))[.!]?$/i;

function available(selector, predicate, root = document) {
    return items(selector, root).find(element => visible(element) && enabled(element) && predicate(element));
}

function setField(labels, value) {
    const field = available('input:not([type="radio"]), textarea',
        element => !element.readOnly && labels.test(name(element)));
    if (!field) return false;
    if (field.type === "datetime-local") value = value.replace(/Z$/, "");
    const setter = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(field), "value").set;
    if (field.value !== value && `${field.value}:00` !== value) {
        setter.call(field, value);
        if (field.value !== value && `${field.value}:00` !== value) return false;
        field.dispatchEvent(new Event("input", {bubbles: true}));
        field.dispatchEvent(new Event("change", {bubbles: true}));
    }
    return field;
}

function setClass(eventClass) {
    const classLabel = new RegExp(`^${eventClass}(?:\\s+\\((?:3002|4002)\\))?$`, "i");
    const select = available("select", element => [...element.options].some(option => classLabel.test(option.label.trim())));
    if (select) {
        const option = [...select.options].find(option => classLabel.test(option.label.trim()));
        if (select.value !== option.value) {
            select.value = option.value;
            select.dispatchEvent(new Event("input", {bubbles: true}));
            select.dispatchEvent(new Event("change", {bubbles: true}));
        }
        return true;
    }
    const choice = available(eventControls, element => classLabel.test(name(element)));
    if (choice) {
        if (!choice.checked && !["aria-checked", "aria-pressed", "aria-selected"].some(
            attr => choice.getAttribute(attr) === "true")) choice.click();
        return true;
    }
    const combo = available('[role="combobox"]', element => /\b(?:event )?class\b/i.test(name(element)));
    if (combo && combo.getAttribute("aria-expanded") !== "true") combo.click();
    return false;
}

function pointAt(element) {
    if (!element) return null;
    element.scrollIntoView({block: "nearest", inline: "nearest"});
    const rect = element.getBoundingClientRect();
    const x = (Math.max(rect.left, 0) + Math.min(rect.right, innerWidth)) / 2;
    const y = (Math.max(rect.top, 0) + Math.min(rect.bottom, innerHeight)) / 2;
    return element.contains(document.elementFromPoint(x, y)) ? {x, y} : null;
}

function prepareSearch(start, end, eventClass, field, value) {
    if (!setClass(eventClass)) {
        const mode = available(eventControls, element => eventModes.test(name(element)));
        if (mode && !mode.checked && mode.getAttribute("aria-selected") !== "true" &&
            mode.getAttribute("aria-pressed") !== "true") mode.click();
        return null;
    }
    if (!setField(/\b(?:start|from)\b/i, start) || !setField(/\b(?:end|to)\b/i, end)) return null;
    const label = field === "user" ? /^(?:user(?:[ ._-]*name)?)(?:\s|$|\()/i
        : /(?:^|[.\s])(?:request |url )?path(?:\s|$|\()/i;
    const filter = setField(label, value);
    if (!filter) return null;
    const submit = element => searchAction.test(name(element));
    return pointAt((filter.form && available(controlSelector, submit, filter.form)) || available(controlSelector, submit));
}

function eventStamp(element) {
    const stamp = text(element).match(/\b(?:2026-01-02[T ]00:00:(\d{2})(?:\.0+)?(?:Z|\+00:00| UTC)?|00:00:(\d{2})(?:\.0+)?(?:Z| UTC))(?![\w.+-])/);
    return stamp ? `2026-01-02T00:00:${stamp[1] ?? stamp[2]}Z` : null;
}

function resultScope() {
    return available('[aria-label], [aria-labelledby]', element => resultRegion.test(name(element)))
        ?? document;
}

function eventRows() {
    const scope = resultScope();
    const resultVisible = element => visible(element) && !element.closest('dialog, [role="dialog"]') &&
        (scope !== document || !element.closest('aside, [role="complementary"]'));
    const rows = items('tbody tr, [role="row"], li, [role="listitem"]', scope).filter(row =>
        resultVisible(row) && !row.querySelector('[role="columnheader"], th[scope="col"]') &&
        !noResults.test(text(row).trim()));
    const withStamp = rows.filter(eventStamp);
    // Count siblings as results even when a malformed row has no timestamp.
    if (withStamp.length) return rows.filter(row => withStamp.some(other => row.parentElement === other.parentElement) &&
        !withStamp.some(other => other !== row && row.contains(other)));
    if (scope !== document && rows.length) return rows;
    const innermost = elements => elements.filter(element =>
        !elements.some(child => child !== element && element.contains(child)));
    const targets = items('summary, button, a[href], [role="button"]', scope)
        .filter(element => resultVisible(element) && eventStamp(element));
    if (targets.length) return innermost(targets);
    return innermost(items("body *", scope).filter(element => resultVisible(element) && eventStamp(element)));
}

function eventResults() {
    const scope = resultScope();
    const busy = !!available('[aria-busy="true"], [role="status"]', element =>
        element.getAttribute("aria-busy") === "true" || /\b(?:searching|loading)\b/i.test(text(element)));
    const empty = items("*", scope).some(element => visible(element) && noResults.test(text(element).trim()));
    return {timestamps: eventRows().map(eventStamp), empty, busy};
}

function eventResultPoint(timestamp) {
    const row = eventRows().find(element => eventStamp(element) === timestamp);
    if (!row) return null;
    return pointAt(available(controlSelector, element => true, row) ||
        row.closest(controlSelector) || row);
}

function eventDetails(raw, eventClass) {
    const patterns = eventClass === "Authentication" ?
        [/(?<![\w.-])ana(?![\w.-])/, /(?<![\d.])192\.0\.2\.10(?![\d.])/, /\b(?:success(?:ful)?|succeeded|accepted)\b/i] :
        [/\bGET\b/, /(?<![\w/])\/health(?![\w/%?.#-])/, /(?<![\d.])200(?![\d.])/];
    const rawDisplays = items("body *").filter(element => visible(element) &&
        (element.textContent === raw && text(element) === raw ||
            element.matches('textarea[readonly]') && element.value === raw));
    const details = [];
    for (const display of rawDisplays) {
        // Walk outward from the raw line and look for separately rendered event values.
        let fieldText = "";
        for (let element = display; element.parentElement && element.parentElement !== document.body;
            element = element.parentElement) {
            for (const sibling of element.parentElement.children) {
                if (sibling === element || !visible(sibling) ||
                    sibling.matches('form, nav, thead, script, style') ||
                    sibling.contains(display)) continue;
                const siblingText = text(sibling);
                fieldText += "\n" + siblingText.split(raw).join("");
            }
            if (patterns.every(pattern => pattern.test(fieldText))) {
                details.push(fieldText.trim());
                break;
            }
        }
    }
    return details;
}
