Grid :: {}.{
    FlightTicket :: [FlightTicket(Str)].{
        from_host : Str -> FlightTicket
        from_host = |raw| FlightTicket(raw)

        to_str : FlightTicket -> Str
        to_str = |FlightTicket(s)| s

        is_eq : FlightTicket, FlightTicket -> Bool
        is_eq = |FlightTicket(a), FlightTicket(b)| a == b
    }

    RowId :: [RowId(Str)].{
        parse : Str -> Try(RowId, [EmptyRowId, InvalidRowId(Str)])
        parse = |raw| {
            trimmed = raw.trim()
            if trimmed.is_empty() {
                Err(EmptyRowId)
            } else {
                bytes = trimmed.to_utf8()
                var $all_digits = True
                for b in bytes {
                    if b < 48 or b > 57 {
                        $all_digits = False
                        break
                    }
                }
                if $all_digits {
                    Ok(RowId(trimmed))
                } else {
                    Err(InvalidRowId(trimmed))
                }
            }
        }

        to_str : RowId -> Str
        to_str = |RowId(s)| s

        is_eq : RowId, RowId -> Bool
        is_eq = |RowId(a), RowId(b)| a == b
    }

    Dataset : [AllEquities, Common, Preferred, ClassA, ClassB]

    VotingFilter : [AllVoting, VotingOnly, NonVoting]

    SortDir : [Asc, Desc]

    SortableCol : [
        InstrumentId,
        ShareClass,
        VotingRights,
        ParValue,
        SharesOutstanding,
    ]

    SortSpec : { col : SortableCol, dir : SortDir }

    GridQuery : {
        dataset : Dataset,
        voting : VotingFilter,
        sort : List(SortSpec),
        filter : Str,
    }

    parse_dataset : Str -> Try(Dataset, [UnknownDataset(Str)])
    parse_dataset = |raw| match raw.trim() {
        "all" => Ok(AllEquities)
        "common" => Ok(Common)
        "preferred" => Ok(Preferred)
        "class_a" => Ok(ClassA)
        "class_b" => Ok(ClassB)
        other => Err(UnknownDataset(other))
    }

    dataset_to_str : Dataset -> Str
    dataset_to_str = |ds| match ds {
        AllEquities => "all"
        Common => "common"
        Preferred => "preferred"
        ClassA => "class_a"
        ClassB => "class_b"
    }

    dataset_label : Dataset -> Str
    dataset_label = |ds| match ds {
        AllEquities => "All Equities"
        Common => "Common"
        Preferred => "Preferred"
        ClassA => "Class A"
        ClassB => "Class B"
    }

    parse_voting_filter : Str -> Try(VotingFilter, [UnknownVotingFilter(Str)])
    parse_voting_filter = |raw| match raw.trim() {
        "all" => Ok(AllVoting)
        "voting" => Ok(VotingOnly)
        "non_voting" => Ok(NonVoting)
        other => Err(UnknownVotingFilter(other))
    }

    voting_filter_to_str : VotingFilter -> Str
    voting_filter_to_str = |vf| match vf {
        AllVoting => "all"
        VotingOnly => "voting"
        NonVoting => "non_voting"
    }

    voting_filter_label : VotingFilter -> Str
    voting_filter_label = |vf| match vf {
        AllVoting => "All Voting"
        VotingOnly => "Voting Only"
        NonVoting => "Non-Voting"
    }
}

expect Grid.parse_dataset("all") == Ok(AllEquities)
expect Grid.parse_dataset(" common ") == Ok(Common)
expect Grid.parse_dataset("preferred") == Ok(Preferred)
expect Grid.parse_dataset("class_a") == Ok(ClassA)
expect Grid.parse_dataset("class_b") == Ok(ClassB)
expect Grid.parse_dataset("bonds") == Err(UnknownDataset("bonds"))

expect Grid.parse_voting_filter("all") == Ok(AllVoting)
expect Grid.parse_voting_filter("voting") == Ok(VotingOnly)
expect Grid.parse_voting_filter("non_voting") == Ok(NonVoting)
expect Grid.parse_voting_filter("invalid") == Err(UnknownVotingFilter("invalid"))

expect match Grid.RowId.parse("1000000") {
    Ok(id) => Grid.RowId.to_str(id) == "1000000"
    Err(_) => False
}
expect Grid.RowId.parse("   ") == Err(EmptyRowId)
expect Grid.RowId.parse("ABC-123") == Err(InvalidRowId("ABC-123"))
