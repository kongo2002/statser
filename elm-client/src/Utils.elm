module Utils exposing (splitByCommas, tryFloat, tryInt)

import Regex


tryInt : String -> Maybe Int
tryInt input =
    String.toInt input


tryFloat : String -> Maybe Float
tryFloat input =
    String.toFloat input


splitByCommas : String -> List String
splitByCommas input =
    let
        rgx =
            Regex.fromString "[ \\t,]+" |> Maybe.withDefault Regex.never

        parts =
            Regex.split rgx input
    in
    List.filter (String.isEmpty >> not) parts
