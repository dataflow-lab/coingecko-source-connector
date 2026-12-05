package com.stitch80.connect.coingecko.converter

import com.stitch80.connect.coingecko.model.CoinDetailData
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct

object CoinDetailConverter {

    private val CATEGORY_PRIORITY = listOf(
        "Stablecoins" to "Stablecoin",
        "Layer 1" to "Layer1",
        "Layer 2" to "Layer2",
        "DeFi" to "DeFi",
        "Decentralized Finance" to "DeFi",
        "Meme" to "MemeCoin",
        "NFT" to "NFT",
        "Gaming" to "Gaming",
        "Exchange" to "Exchange",
        "Privacy" to "Privacy",
        "Oracle" to "Oracle",
        "Storage" to "Storage",
    )

    val SCHEMA: Schema = SchemaBuilder.struct()
        .name("com.stitch80.connect.coingecko.avro.CoinMetadataEvent")
        .field("coinId", Schema.STRING_SCHEMA)
        .field("symbol", Schema.STRING_SCHEMA)
        .field("name", Schema.STRING_SCHEMA)
        .field("category", Schema.STRING_SCHEMA)
        .field("genesisDate", Schema.OPTIONAL_STRING_SCHEMA)
        .field("website", Schema.OPTIONAL_STRING_SCHEMA)
        .field("ingestionTime", Schema.INT64_SCHEMA)
        .build()

    fun toStruct(data: CoinDetailData, ingestionTime: Long): Struct =
        Struct(SCHEMA)
            .put("coinId", data.id)
            .put("symbol", data.symbol)
            .put("name", data.name)
            .put("category", extractCategory(data.categories))
            .put("genesisDate", data.genesisDate)
            .put("website", data.links?.homepage?.firstOrNull { it.isNotBlank() })
            .put("ingestionTime", ingestionTime)

    fun extractCategory(categories: List<String>): String {
        for ((keyword, label) in CATEGORY_PRIORITY) {
            if (categories.any { it.contains(keyword, ignoreCase = true) }) {
                return label
            }
        }
        return "Other"
    }
}
