module Fields exposing
    ( empty
    , getAggregation
    , getRateLimits
    , getStorage
    , setField
    )

import Dict
import Types exposing (Aggregation, AggregationForm, FieldKey(..), Forms, RateLimit, Storage, StorageForm)
import Utils


empty : Forms
empty =
    { nodeName = ""
    , aggregation = { name = "", pattern = "", aggregation = "", factor = "" }
    , storage = { name = "", pattern = "", retentions = "" }
    , rateLimits = Dict.empty
    }


getAggregation : Forms -> Aggregation
getAggregation { aggregation } =
    { name = aggregation.name
    , aggregation = aggregation.aggregation
    , pattern = aggregation.pattern
    , factor = Utils.tryFloat aggregation.factor |> Maybe.withDefault 0.5
    }


getStorage : Forms -> Storage
getStorage { storage } =
    { name = storage.name
    , pattern = storage.pattern
    , retentions = Utils.splitByCommas storage.retentions
    }


getRateLimits : List RateLimit -> Forms -> List RateLimit
getRateLimits current forms =
    let
        getLimit { typ } =
            Dict.get typ forms.rateLimits
                |> Maybe.andThen Utils.tryInt
                |> Maybe.map (RateLimit typ)
    in
    List.filterMap getLimit current


setField : FieldKey -> String -> Forms -> Forms
setField key value forms =
    let
        setAggregation : (AggregationForm -> AggregationForm) -> Forms
        setAggregation f =
            { forms | aggregation = f forms.aggregation }

        setStorage : (StorageForm -> StorageForm) -> Forms
        setStorage f =
            { forms | storage = f forms.storage }
    in
    case key of
        NodeNameKey ->
            { forms | nodeName = value }

        AggregationNameKey ->
            setAggregation (\form -> { form | name = value })

        AggregationPatternKey ->
            setAggregation (\form -> { form | pattern = value })

        AggregationAggregationKey ->
            setAggregation (\form -> { form | aggregation = value })

        AggregationFactorKey ->
            setAggregation (\form -> { form | factor = value })

        StorageNameKey ->
            setStorage (\form -> { form | name = value })

        StoragePatternKey ->
            setStorage (\form -> { form | pattern = value })

        StorageRetentionsKey ->
            setStorage (\form -> { form | retentions = value })

        RateLimitsKey typ ->
            { forms | rateLimits = Dict.insert typ value forms.rateLimits }
