package com.stitch80.connect.coingecko.model

import com.fasterxml.jackson.annotation.JsonIgnoreProperties
import com.fasterxml.jackson.annotation.JsonProperty

@JsonIgnoreProperties(ignoreUnknown = true)
data class CoinDetailData(
    @JsonProperty("id") val id: String,
    @JsonProperty("symbol") val symbol: String,
    @JsonProperty("name") val name: String,
    @JsonProperty("categories") val categories: List<String> = emptyList(),
    @JsonProperty("genesis_date") val genesisDate: String? = null,
    @JsonProperty("links") val links: CoinLinks? = null,
)

@JsonIgnoreProperties(ignoreUnknown = true)
data class CoinLinks(
    @JsonProperty("homepage") val homepage: List<String> = emptyList(),
)
