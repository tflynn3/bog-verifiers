// Read the public UI through visible labels, controls and rendered row text.
const items = (selector, root = document) => [...root.querySelectorAll(selector)];
const text = element => element.innerText ?? element.textContent;
const visible = element => element.getClientRects().length > 0 &&
    getComputedStyle(element).visibility === "visible" &&
    !element.closest("[hidden]");
const enabled = element => !element.matches(":disabled") && !element.closest('[aria-disabled="true"], [inert]');
const controlSelector = 'button, a[href], [role="button"], [role="tab"], input[type="button"], input[type="submit"]';

function name(element) {
    const references = element.getAttribute("aria-labelledby")?.trim().split(/\s+/) ?? [];
    const referenceText = references.map(id => document.getElementById(id)?.textContent ?? "").join(" ").trim();
    const labelText = [...(element.labels ?? [])].map(text).join(" ").trim();
    return (referenceText || element.getAttribute("aria-label") || labelText || text(element) ||
        element.getAttribute("placeholder") || element.getAttribute("value") || "").trim();
}

function control(label) {
    return items(controlSelector).find(element => visible(element) && enabled(element) && name(element) === label);
}

function fill(label, value) {
    const element = items('input, textarea').find(field => visible(field) && enabled(field) &&
        !field.readOnly && name(field) === label);
    if (!element) return false;
    element.focus();
    // A field labeled UTC can also use the browser's zone-free date/time control.
    if (element.type === "datetime-local") value = value.slice(0, -1);
    const setter = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(element), "value").set;
    setter.call(element, value);
    if (element.value !== value && `${element.value}:00` !== value) return false;
    element.dispatchEvent(new Event("input", {bubbles: true}));
    element.dispatchEvent(new Event("change", {bubbles: true}));
    return true;
}

function clickPoint(label) {
    const element = control(label);
    if (!element) return null;
    element.scrollIntoView({block: "nearest", inline: "nearest"});
    const rect = element.getBoundingClientRect();
    const x = (Math.max(rect.left, 0) + Math.min(rect.right, innerWidth)) / 2;
    const y = (Math.max(rect.top, 0) + Math.min(rect.bottom, innerHeight)) / 2;
    const hit = document.elementFromPoint(x, y);
    return element.contains(hit) ? {x, y} : null;
}

function visibleText(label) {
    return (document.body?.innerText ?? "").split("\n").some(line => line.trim() === label) ||
        items("body *").some(element => visible(element) && text(element).trim() === label);
}

const utc = String.raw`\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z`;
const timestamp = new RegExp(`^${utc}$`);
const rowText = new RegExp(`^(${utc})\\s+([\\s\\S]*)$`);
const rowBoundary = new RegExp(`\\n(?=${utc}\\s)`);

function renderedRows(element) {
    const fields = [...element.children].filter(visible).map(text);
    if (fields.length === 2) {
        const index = fields.findIndex(field => timestamp.test(field.trim()));
        if (index !== -1) return [[fields[index].trim(), fields[1 - index]]];
    }
    const lines = text(element).trimStart().split(rowBoundary);
    const matches = lines.map(line => rowText.exec(line));
    return matches.every(Boolean) ? matches.map(match => [match[1], match[2]]) : [];
}

function rows() {
    const candidates = items('tbody tr, [role="row"], li, [role="listitem"], [role="log"] > *').filter(visible);
    const structured = candidates.filter(element =>
        !candidates.some(child => child !== element && element.contains(child)) &&
        text(element).trim() !== "No results" &&
        (element.querySelector('td, [role="cell"], [role="gridcell"]') || renderedRows(element).length));
    if (structured.length) {
        return structured.flatMap(element => {
            const parsed = renderedRows(element);
            return parsed.length ? parsed : [[null, text(element)]];
        });
    }
    // A UI can render rows as plain blocks or preformatted lines without a table or list.
    const blocks = items("body *").filter(element => visible(element) && renderedRows(element).length);
    return blocks.filter(element => !blocks.some(child => child !== element && element.contains(child)))
        .flatMap(renderedRows);
}

function snapshot(status) {
    return {rows: rows(), status: status === null || visibleText(status), next: !!control("Next")};
}
