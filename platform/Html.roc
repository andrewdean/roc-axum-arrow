Html :: [
    Element({ tag : Str, attrs : List({ name : Str, value : Str }), children : List(Html) }),
    Text(Str),
].{
    Attr : { name : Str, value : Str }

    attr : Str, Str -> Attr
    attr = |name, value| { name, value }

    text : Str -> Html
    text = |s| Text(s)

    element : Str, List(Attr), List(Html) -> Html
    element = |tag, attrs, children| Element({ tag, attrs, children })

    div : List(Attr), List(Html) -> Html
    div = |attrs, children| element("div", attrs, children)

    header : List(Attr), List(Html) -> Html
    header = |attrs, children| element("header", attrs, children)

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
