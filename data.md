SPX/SPXW market-data provider → live/historical SPX price, bid/ask, timestamps, trades, volume, highs/lows, and quote data.

SPXW options-data provider → the full options chain: expiration, strike, call/put, bid/ask, bid/ask size, volume, open interest, implied volatility, and—when supplied—Greeks.

Internally calculated from that data → Delta, Gamma, Theta, Vega; spreads/liquidity; realized volatility; returns; ranges; swing highs/lows; trend/range structure; compression/expansion; support/resistance candidate zones; volume statistics; and other quantitative indicators.

Related-market feeds → contextual data such as ES, SPY, volatility measures, market breadth, and other specifically selected correlated markets. These provide confirmation/contradiction context rather than assumed causal signals.

Economic/calendar data provider → scheduled economic events, event timestamps, market sessions, holidays, early closes, and other known calendar events that could affect interpretation.

Options-chain analytics → derives contextual information such as IV skew/smile, IV changes, strike concentrations, liquidity conditions, Greek sensitivities, and—with clearly stated assumptions—aggregate exposure estimates.

Historical database / data lake → stores previous market + options observations so the system can perform historical replay, regime comparisons, backtesting, similar-market-state searches, model training, and validation.

Your journal/process database → stores your checklist, observations, reasoning, confidence, rule adherence, and post-session review, so the Behavior Coach can help you improve your process rather than choose trades.

System telemetry → collects feed latency, missing data, stale quotes, disconnects, model versions, agent outputs, errors, and data-quality information so the system knows when not to trust itself.

Models receive the validated data → determine things such as market regime, trend vs. consolidation, volatility/liquidity state, candidate zones, unusual conditions, historical similarity, and uncertainty.

Agents receive the models/features—not raw guesses → the Structure Analyst, Breakout Skeptic, Consolidation Analyst, Options Context Analyst, Cross-Market Analyst, Scenario Challenger, Risk Guardian, and Evidence Synthesizer compare the evidence and disagreements.

You ultimately see → what the market appears to be doing + important zones + supporting evidence + contradictory evidence + options context + uncertainty + invalidation conditions + data health + “insufficient evidence” when appropriate.

In one line

Licensed market/options/event feeds → validated raw data → calculated features → quantitative models → specialist agents → Risk Guardian → simple evidence/uncertainty dashboard → you make the decision.