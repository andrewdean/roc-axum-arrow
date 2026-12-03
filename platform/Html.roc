Html :: [
    Element({ tag : Str, attrs : List({ name : Str, value : Str }), children : List(Html) }),
    Text(Str),
].{
    Attr : { name : Str, value : Str }

    attr : Str, Str -> Attr
    attr = |name, value| { name, value }

    # Typed HTML & Datastar attribute builders (inspired by joy-html)

    id : Str -> Attr
    id = |v| attr("id", v)

    class : Str -> Attr
    class = |v| attr("class", v)

    href : Str -> Attr
    href = |v| attr("href", v)

    role : Str -> Attr
    role = |v| attr("role", v)

    type_button : Attr
    type_button = attr("type", "button")

    aria_label : Str -> Attr
    aria_label = |v| attr("aria-label", v)

    aria_live : Str -> Attr
    aria_live = |v| attr("aria-live", v)

    aria_selected : Bool -> Attr
    aria_selected = |b| attr("aria-selected", if b { "true" } else { "false" })

    aria_pressed : Bool -> Attr
    aria_pressed = |b| attr("aria-pressed", if b { "true" } else { "false" })

    ds_on : Str, Str -> Attr
    ds_on = |event_name, expr| attr("data-on:${event_name}", expr)

    ds_post_action : Str, Str -> Str
    ds_post_action = |session_id, action| "@post('/session/${session_id}/action/${action}')"

    ds_ignore_island : List(Attr)
    ds_ignore_island = [attr("data-ignore", ""), attr("data-ignore-morph", "")]

    text : Str -> Html
    text = |s| Text(s)

    element : Str, List(Attr), List(Html) -> Html
    element = |tag, attrs, children| Element({ tag, attrs, children })

    div : List(Attr), List(Html) -> Html
    div = |attrs, children| element("div", attrs, children)

    header : List(Attr), List(Html) -> Html
    header = |attrs, children| element("header", attrs, children)

    nav : List(Attr), List(Html) -> Html
    nav = |attrs, children| element("nav", attrs, children)

    h1 : List(Attr), List(Html) -> Html
    h1 = |attrs, children| element("h1", attrs, children)

    section : List(Attr), List(Html) -> Html
    section = |attrs, children| element("section", attrs, children)

    span : List(Attr), List(Html) -> Html
    span = |attrs, children| element("span", attrs, children)

    p : List(Attr), List(Html) -> Html
    p = |attrs, children| element("p", attrs, children)

    strong : List(Attr), List(Html) -> Html
    strong = |attrs, children| element("strong", attrs, children)

    code : List(Attr), List(Html) -> Html
    code = |attrs, children| element("code", attrs, children)

    button : List(Attr), List(Html) -> Html
    button = |attrs, children| element("button", attrs, children)

    a : List(Attr), List(Html) -> Html
    a = |attrs, children| element("a", attrs, children)

    escape : Str -> Str
    escape = |raw|
        raw
        .replace_each("&", "&amp;")
        .replace_each("<", "&lt;")
        .replace_each(">", "&gt;")
        .replace_each("\"", "&quot;")
        .replace_each("'", "&#39;")

    render : Html -> Str
    render = |node| match node {
        Text(s) => escape(s)
        Element({ tag, attrs, children }) => {
            attr_parts = attrs.map(|{ name, value }|
                if value.is_empty() {
                    " ${name}"
                } else {
                    " ${name}=\"${escape(value)}\""
                }
            )
            attr_str = Str.join_with(attr_parts, "")
            inner = Str.join_with(children.map(render), "")
            "<${tag}${attr_str}>${inner}</${tag}>"
        }
    }
}
