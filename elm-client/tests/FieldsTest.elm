module FieldsTest exposing (suite)

import Dict
import Expect
import Fields
import Test exposing (Test, describe, test)
import Types exposing (FieldKey(..))


suite : Test
suite =
    describe "Fields"
        [ test "getAggregation maps every input to its own field" <|
            \_ ->
                Fields.empty
                    |> Fields.setField AggregationNameKey "name"
                    |> Fields.setField AggregationPatternKey "^foo\\."
                    |> Fields.setField AggregationAggregationKey "max"
                    |> Fields.setField AggregationFactorKey "0.3"
                    |> Fields.getAggregation
                    |> Expect.equal { name = "name", pattern = "^foo\\.", aggregation = "max", factor = 0.3 }
        , test "getStorage splits retentions on commas and whitespace" <|
            \_ ->
                Fields.empty
                    |> Fields.setField StorageRetentionsKey " 10:1h,60:1d  1h:1y, "
                    |> Fields.getStorage
                    |> .retentions
                    |> Expect.equal [ "10:1h", "60:1d", "1h:1y" ]
        , test "getRateLimits keeps only limits with a valid new value" <|
            \_ ->
                Fields.empty
                    |> Fields.setField (RateLimitsKey "create") "30"
                    |> Fields.setField (RateLimitsKey "update") "many"
                    |> Fields.getRateLimits [ { typ = "create", limit = 25 }, { typ = "update", limit = 500 } ]
                    |> Expect.equal [ { typ = "create", limit = 30 } ]
        , test "rate limit inputs do not share a key" <|
            \_ ->
                Fields.empty
                    |> Fields.setField (RateLimitsKey "update") "1"
                    |> Fields.setField (RateLimitsKey "delete") "2"
                    |> .rateLimits
                    |> Expect.equal (Dict.fromList [ ( "update", "1" ), ( "delete", "2" ) ])
        ]
