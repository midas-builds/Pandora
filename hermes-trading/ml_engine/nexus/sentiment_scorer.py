"""
News Sentiment Scorer

Pipeline:
  1. VADER sentiment on news titles (fast, no API call)
  2. Keyword scoring: bullish/bearish keyword dictionary ±0.1 each hit
  3. Top-3 with impact > 0.7 receive Haiku analysis (parallel, ~300ms)
  4. Return NewsScores with impact score, sentiment, catalyst flag, headlines, haiku summary

Output: NewsScores dataclass
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from typing import List, Dict, Any, Optional
import time

logger = logging.getLogger(__name__)

BULLISH_KEYWORDS = [
    "ETF", "institutional", "BlackRock", "accumulation",
    "halving", "adoption", "approval", "inflow", "upgrade",
    "breakout", "pump", "moon", "surge", "rally", "buy",
    "accumulate", "bullish", "long", "support", "recovery",
]

BEARISH_KEYWORDS = [
    "hack", "exploit", "SEC", "ban", "crash", "FUD",
    "liquidation", "scam", "breach", "seized",
    "dump", "bear", "sell", "resistance", "panic",
    "regulation", "downgrade", "outflow",
]


@dataclass
class NewsScores:
    """Scores for news sentiment analysis."""
    news_impact_score: float
    news_sentiment: str  # "bullish", "bearish", "neutral"
    news_catalyst_near: bool
    top_headlines: List[str]
    haiku_summary: str


class NewsSentimentScorer:
    """
    Score news sentiment using VADER + keyword analysis.

    Features:
      - VADER sentiment scoring (offline, <5ms total)
      - Keyword impact scoring
      - Haiku analysis for high-impact headlines (parallel)
      - Returns NewsScores with all required fields
    """

    def __init__(self):
        self._vader_initialized = False
        self._vader_analyzer = None

    def _init_vader(self):
        """Initialize VADER sentiment analyzer."""
        if not self._vader_initialized:
            try:
                from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer
                self._vader_analyzer = SentimentIntensityAnalyzer()
                self._vader_initialized = True
            except ImportError:
                logger.warning("vaderSentiment not installed")
                self._vader_initialized = False

    def _vader_score(self, text: str) -> float:
        """Get VADER compound score for text."""
        if not self._vader_initialized:
            self._init_vader()

        if self._vader_analyzer:
            return self._vader_analyzer.polarity_scores(text)["compound"]
        return 0.0

    def _keyword_impact(self, headline: str) -> float:
        """Calculate keyword impact score for headline."""
        text_lower = headline.lower()
        score = 0.0

        for kw in BULLISH_KEYWORDS:
            if kw.lower() in text_lower:
                score += 0.15  # Slightly higher weight for keywords

        for kw in BEARISH_KEYWORDS:
            if kw.lower() in text_lower:
                score -= 0.15

        return score

    def _classify(self, vader_scores: Dict[str, float], impact_scores: Dict[str, float]) -> str:
        """Classify overall sentiment."""
        if not vader_scores:
            return "neutral"

        # Weighted average
        total_vader = sum(vader_scores.values())
        total_impact = sum(impact_scores.values())

        # Normalize
        avg_vader = total_vader / len(vader_scores) if vader_scores else 0
        avg_impact = total_impact / len(impact_scores) if impact_scores else 0

        # Combined score
        combined = 0.6 * avg_vader + 0.4 * avg_impact

        if combined > 0.2:
            return "bullish"
        elif combined < -0.2:
            return "bearish"
        else:
            return "neutral"

    async def _haiku_analysis_async(self, top_headlines: List[Dict]) -> str:
        """
        Analyze top headlines with Haiku for nuanced sentiment.
        Runs in parallel, ~300ms.

        TODO: Implement actual Haiku API call
        """
        # Placeholder - in production, this would call Claude Haiku
        # with the top 3 headlines and return a concise summary
        return ""

    async def score_cycle(self, redis_client) -> NewsScores:
        """
        Score news headlines from Redis stream.

        Args:
            redis_client: Redis client connected to hermes:news_raw stream

        Returns:
            NewsScores with all calculated metrics
        """
        # Get latest headlines from Redis stream
        try:
            headlines_raw = await redis_client.xrevrange(
                "hermes:news_raw",
                count=50
            )
        except Exception as e:
            logger.error(f"Failed to read news from Redis: {e}")
            return NewsScores(
                news_impact_score=0.0,
                news_sentiment="neutral",
                news_catalyst_near=False,
                top_headlines=[],
                haiku_summary="",
            )

        # Parse headlines
        headlines = []
        for item in headlines_raw:
            # item is (stream_id, dict_of_fields)
            if len(item) >= 2:
                _, data = item
                if isinstance(data, dict):
                    headline = {
                        "id": data.get(b"id", b"").decode() if isinstance(data.get(b"id"), bytes) else data.get("id", ""),
                        "headline": data.get(b"headline", b"").decode() if isinstance(data.get(b"headline"), bytes) else data.get("headline", ""),
                        "source": data.get(b"source", b"").decode() if isinstance(data.get(b"source"), bytes) else data.get("source", ""),
                    }
                    headlines.append(headline)

        if not headlines:
            return NewsScores(
                news_impact_score=0.0,
                news_sentiment="neutral",
                news_catalyst_near=False,
                top_headlines=[],
                haiku_summary="",
            )

        # Step 1: VADER score for all headlines (offline, <5ms total)
        vader_scores = {
            h["id"]: self._vader_score(h["headline"])
            for h in headlines
        }

        # Step 2: Keyword impact scoring
        impact_scores = {
            h["id"]: self._keyword_impact(h["headline"])
            for h in headlines
        }

        # Step 3: Top-3 with impact > 0.7 get Haiku analysis (parallel, ~300ms)
        top3 = sorted(headlines, key=lambda h: impact_scores.get(h["id"], 0), reverse=True)[:3]

        haiku_summary = ""
        if any(impact_scores.get(h["id"], 0) > 0.7 for h in top3):
            # Run Haiku analysis in parallel
            haiku_summary = await self._haiku_analysis_async(top3)

        # Calculate final scores
        max_impact = max(impact_scores.values(), default=0.0)
        sentiment = self._classify(vader_scores, impact_scores)
        catalyst_near = any(s > 0.85 for s in impact_scores.values())

        return NewsScores(
            news_impact_score=round(max_impact, 3),
            news_sentiment=sentiment,
            news_catalyst_near=catalyst_near,
            top_headlines=[h["headline"] for h in top3],
            haiku_summary=haiku_summary,
        )

    def score_headlines_sync(self, headlines: List[str]) -> NewsScores:
        """
        Synchronous version for testing or non-async contexts.

        Args:
            headlines: List of headline strings

        Returns:
            NewsScores with calculated metrics
        """
        if not headlines:
            return NewsScores(
                news_impact_score=0.0,
                news_sentiment="neutral",
                news_catalyst_near=False,
                top_headlines=[],
                haiku_summary="",
            )

        # VADER scores
        vader_scores = {str(i): self._vader_score(h) for i, h in enumerate(headlines)}

        # Keyword impact
        impact_scores = {str(i): self._keyword_impact(h) for i, h in enumerate(headlines)}

        # Top 3
        top_indices = sorted(
            range(len(headlines)),
            key=lambda i: impact_scores.get(str(i), 0),
            reverse=True
        )[:3]

        max_impact = max(impact_scores.values())
        sentiment = self._classify(vader_scores, impact_scores)
        catalyst_near = any(s > 0.85 for s in impact_scores.values())

        return NewsScores(
            news_impact_score=round(max_impact, 3),
            news_sentiment=sentiment,
            news_catalyst_near=catalyst_near,
            top_headlines=[headlines[i] for i in top_indices],
            haiku_summary="",
        )
