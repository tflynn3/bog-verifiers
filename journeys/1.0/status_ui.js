// Match rendered text and common label/value structures without relying on private selectors.
const normalize = text => text.replace(/\s+/g, " ").trim();
const visible = element => element.getClientRects().length > 0 &&
    element.checkVisibility({checkOpacity: true, checkVisibilityCSS: true});
const rendered = element => normalize(element.innerText ?? "");

function followingValue(label) {
    for (let node = label.nextSibling; node; node = node.nextSibling) {
        if (node.nodeType === Node.TEXT_NODE) {
            const value = normalize(node.textContent);
            if (value) return value;
        } else if (node.nodeType === Node.ELEMENT_NODE && visible(node)) {
            const value = rendered(node);
            if (value) return value;
        }
    }
    return "";
}

function statusSnapshot(labels, url) {
    const navigation = performance.getEntriesByType("navigation")[0];
    if (document.readyState !== "complete" || !navigation) return null;
    const http = navigation.responseStatus;
    const redirected = navigation.redirectCount > 0 || location.href !== url;
    if (redirected || http !== 200 || !document.body) return {http, redirected, fields: null};

    const elements = [...document.body.querySelectorAll("*")].filter(visible);
    const title = elements.find(element => rendered(element) === "Database status");
    if (!title) return {http, redirected, fields: null};

    // A semantic section bounds the search. A plain heading can also introduce a
    // group of sibling rows inside main or a generic container.
    const section = title.closest('section, article, [role="region"]');
    const candidates = elements.filter(element =>
        (!section || section.contains(element)) &&
        (title.compareDocumentPosition(element) & Node.DOCUMENT_POSITION_FOLLOWING));
    const fields = {};
    for (const label of labels) {
        const named = candidates.findLast(element =>
            [label, label + ":"].includes(rendered(element)));
        if (named) {
            // Start at the innermost label and allow wrappers around it.
            for (let element = named; element && [label, label + ":"].includes(rendered(element));
                element = element.parentElement) {
                const value = followingValue(element);
                if (value) {
                    fields[label] = value;
                    break;
                }
            }
        }
        if (!named) {
            // A label and value can share a visible line, for example in a paragraph.
            const prefix = label + ":";
            const starts = text => text.startsWith(prefix);
            const inline = candidates.findLast(element => starts(rendered(element)));
            if (inline) fields[label] = rendered(inline).slice(prefix.length).trim();
        }
    }
    return {http, redirected, fields};
}
