import pf.Query

# Pure Roc domain model for `equity-000.csv`.
# Compiles domain ADTs into generic `Query.Predicate` values executed by the prebuilt host.

Equity :: {}.{
    ShareClass : [AllClasses, Common, Preferred, ClassA, ClassB]

    VotingFilter : [AllVoting, VotingOnly, NonVoting]

    State : {
        share_class : ShareClass,
        voting : VotingFilter,
    }

    source_file : Str
    source_file = "equity-000.csv"

    row_id_col : Str
    row_id_col = "instrument_id"

    col_config_json : Str
    col_config_json = "{\"instrument_id\":{\"format\":\"id\",\"maxWidth\":150},\"share_class\":{\"maxWidth\":150},\"voting_rights\":{\"format\":\"bool\",\"maxWidth\":145},\"par_value\":{\"format\":\"usd\",\"maxWidth\":135},\"shares_outstanding\":{\"format\":\"int\"}}"

    default_state : State
    default_state = {
        share_class: AllClasses,
        voting: AllVoting,
    }

    default_sort : List(Query.SortSpec)
    default_sort = [Query.asc("instrument_id")]

    parse_share_class : Str -> Try(ShareClass, [UnknownFilter(Str)])
    parse_share_class = |raw| match raw.trim() {
        "all" => Ok(AllClasses)
        "common" => Ok(Common)
        "COMMON" => Ok(Common)
        "preferred" => Ok(Preferred)
        "PREFERRED" => Ok(Preferred)
        "class_a" => Ok(ClassA)
        "A" => Ok(ClassA)
        "class_b" => Ok(ClassB)
        "B" => Ok(ClassB)
        other => Err(UnknownFilter(other))
    }

    share_class_to_str : ShareClass -> Str
    share_class_to_str = |sc| match sc {
        AllClasses => "all"
        Common => "common"
        Preferred => "preferred"
        ClassA => "class_a"
        ClassB => "class_b"
    }

    share_class_label : ShareClass -> Str
    share_class_label = |sc| match sc {
        AllClasses => "All Equities"
        Common => "Common"
        Preferred => "Preferred"
        ClassA => "Class A"
        ClassB => "Class B"
    }

    parse_voting : Str -> Try(VotingFilter, [UnknownFilter(Str)])
    parse_voting = |raw| match raw.trim() {
        "all" => Ok(AllVoting)
        "voting" => Ok(VotingOnly)
        "non_voting" => Ok(NonVoting)
        other => Err(UnknownFilter(other))
    }

    voting_to_str : VotingFilter -> Str
    voting_to_str = |vf| match vf {
        AllVoting => "all"
        VotingOnly => "voting"
        NonVoting => "non_voting"
    }

    voting_label : VotingFilter -> Str
    voting_label = |vf| match vf {
        AllVoting => "All Voting"
        VotingOnly => "Voting Only"
        NonVoting => "Non-Voting"
    }

    to_predicates : State -> List(Query.Predicate)
    to_predicates = |st| {
        sc_preds = match st.share_class {
            AllClasses => []
            Common => [Query.eq("share_class", "COMMON")]
            Preferred => [Query.eq("share_class", "PREFERRED")]
            ClassA => [Query.eq("share_class", "A")]
            ClassB => [Query.eq("share_class", "B")]
        }
        vf_preds = match st.voting {
            AllVoting => []
            VotingOnly => [Query.eq("voting_rights", "true")]
            NonVoting => [Query.eq("voting_rights", "false")]
        }
        sc_preds.concat(vf_preds)
    }

    summary : State -> Str
    summary = |st| "${share_class_label(st.share_class)} · ${voting_label(st.voting)}"

    chart_spec : State -> { title : Str, group_by : Str, value_col : Str, value_label : Str, filter_key : Str, active_value : Str }
    chart_spec = |st| {
        active = match st.share_class {
            AllClasses => ""
            Common => "COMMON"
            Preferred => "PREFERRED"
            ClassA => "A"
            ClassB => "B"
        }
        {
            title: "Equities by Share Class",
            group_by: "share_class",
            value_col: "shares_outstanding",
            value_label: "Shares Outstanding",
            filter_key: "share_class",
            active_value: active,
        }
    }

    kpi_spec : { price_col : Str, value_col : Str, value_label : Str, price_label : Str }
    kpi_spec = {
        price_col: "",
        value_col: "shares_outstanding",
        value_label: "Shares Outstanding",
        price_label: "",
    }
}

expect Equity.parse_share_class("preferred") == Ok(Preferred)
expect Equity.parse_share_class("bonds") == Err(UnknownFilter("bonds"))
expect Equity.parse_voting("non_voting") == Ok(NonVoting)
expect Equity.to_predicates({ share_class: Preferred, voting: NonVoting }).len() == 2
expect Equity.to_predicates(Equity.default_state).len() == 0
