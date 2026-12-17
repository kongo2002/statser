module HistoryTest exposing (suite)

import Dict
import Expect
import History
import Test exposing (Test, describe, test)


suite : Test
suite =
    describe "History.record"
        [ test "keeps the newest 20 samples per stat, newest first" <|
            \_ ->
                List.range 1 25
                    |> List.foldl (\ts -> History.record ts (Dict.singleton "writes" { value = toFloat ts })) History.empty
                    |> Dict.get "writes"
                    |> Expect.equal (Just (List.range 6 25 |> List.reverse |> List.map (\ts -> ( ts, toFloat ts ))))
        ]
