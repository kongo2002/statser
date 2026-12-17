module TypesTest exposing (suite)

import Dict
import Expect
import Json.Decode as Decode
import Test exposing (Test, describe, test)
import Time
import Types exposing (StatType(..))


metrics : String
metrics =
    """
    {"timestamp":1797546905,
     "stats":[{"name":"writes","type":"counter","value":1.0},
              {"name":"creates-queue-size","type":"average","value":0.5}],
     "health":[{"name":"router","timestamp":1797546899,"good":false}]}
    """


suite : Test
suite =
    describe "Types.mkStats"
        [ test "decodes the metrics endpoint" <|
            \_ ->
                Decode.decodeString Types.mkStats metrics
                    |> Expect.equal
                        (Ok
                            ( Dict.fromList
                                [ ( "writes", { name = "writes", value = 1.0, typ = Counter } )
                                , ( "creates-queue-size", { name = "creates-queue-size", value = 0.5, typ = Average } )
                                ]
                            , [ { name = "router", good = False, timestamp = Time.millisToPosix 1797546899000 } ]
                            , 1797546905
                            )
                        )
        ]
