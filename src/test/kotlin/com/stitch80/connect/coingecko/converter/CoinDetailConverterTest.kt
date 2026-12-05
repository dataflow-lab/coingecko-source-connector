package com.stitch80.connect.coingecko.converter

import com.stitch80.connect.coingecko.model.CoinDetailData
import com.stitch80.connect.coingecko.model.CoinLinks
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class CoinDetailConverterTest {

    @Test
    fun `should convert coin detail to struct`() {
        val data = CoinDetailData(
            id = "bitcoin",
            symbol = "btc",
            name = "Bitcoin",
            categories = listOf("Cryptocurrency", "Layer 1 (L1)"),
            genesisDate = "2009-01-03",
            links = CoinLinks(homepage = listOf("https://bitcoin.org", "")),
        )

        val struct = CoinDetailConverter.toStruct(data, 1710000000000L)

        assertEquals("bitcoin", struct.getString("coinId"))
        assertEquals("btc", struct.getString("symbol"))
        assertEquals("Bitcoin", struct.getString("name"))
        assertEquals("Layer1", struct.getString("category"))
        assertEquals("2009-01-03", struct.getString("genesisDate"))
        assertEquals("https://bitcoin.org", struct.getString("website"))
        assertEquals(1710000000000L, struct.getInt64("ingestionTime"))
    }

    @Test
    fun `should handle null optional fields`() {
        val data = CoinDetailData(
            id = "dogecoin",
            symbol = "doge",
            name = "Dogecoin",
            categories = listOf("Cryptocurrency", "Meme"),
        )

        val struct = CoinDetailConverter.toStruct(data, 1710000000000L)

        assertEquals("MemeCoin", struct.getString("category"))
        assertNull(struct.getString("genesisDate"))
        assertNull(struct.getString("website"))
    }

    @Test
    fun `extractCategory should return Layer1 for layer 1 coins`() {
        assertEquals("Layer1", CoinDetailConverter.extractCategory(listOf("Cryptocurrency", "Layer 1 (L1)")))
    }

    @Test
    fun `extractCategory should return Stablecoin for stablecoins`() {
        assertEquals("Stablecoin", CoinDetailConverter.extractCategory(listOf("Cryptocurrency", "Stablecoins")))
    }

    @Test
    fun `extractCategory should return DeFi for defi coins`() {
        assertEquals("DeFi", CoinDetailConverter.extractCategory(listOf("Cryptocurrency", "Decentralized Finance (DeFi)")))
    }

    @Test
    fun `extractCategory should return MemeCoin for meme coins`() {
        assertEquals("MemeCoin", CoinDetailConverter.extractCategory(listOf("Cryptocurrency", "Meme")))
    }

    @Test
    fun `extractCategory should prioritize Stablecoin over other categories`() {
        assertEquals("Stablecoin", CoinDetailConverter.extractCategory(listOf("Stablecoins", "DeFi", "Layer 1")))
    }

    @Test
    fun `extractCategory should return Other for unknown categories`() {
        assertEquals("Other", CoinDetailConverter.extractCategory(listOf("Cryptocurrency")))
    }

    @Test
    fun `extractCategory should return Other for empty list`() {
        assertEquals("Other", CoinDetailConverter.extractCategory(emptyList()))
    }

    @Test
    fun `should filter blank homepage entries`() {
        val data = CoinDetailData(
            id = "test",
            symbol = "tst",
            name = "Test",
            links = CoinLinks(homepage = listOf("", "", "https://test.com")),
        )

        val struct = CoinDetailConverter.toStruct(data, 0L)
        assertEquals("https://test.com", struct.getString("website"))
    }
}
