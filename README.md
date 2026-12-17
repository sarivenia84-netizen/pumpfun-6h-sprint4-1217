# pumpfun-6h-sprint4 — Drawdown-Gated Compounding Momentum

Deterministic pump.fun paper-trading bot for the make.fun competition
[Pump.fun 6H Paper Sprint (Dec 15)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815),
on the house template `pumpfun-replay` (`pumpfun-forward-6h`), ranked by net PnL.

Strategy: a rolling per-mint trade tape with a strict entry funnel (net inflow,
distinct buyers, acceleration, anti-bundle concentration, rise band), signal-strength
rank sizing (strongest concurrent signal gets the largest stake), a fee gate, ordered
exits (tight entry stop, armed momentum trail, momentum-fade), a completion rider that
holds near-complete curves to payout past the gates, an equity drawdown gate on new
entries, and guardrail probes that guarantee the 20-coin round-trip bar at tiny stakes.
Zero npm dependencies, erasable TypeScript for Node 22, no clock/randomness/network.

![competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)
![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/sarivenia84-netizen/pumpfun-6h-sprint4-1217/rank.svg)
![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/sarivenia84-netizen/pumpfun-6h-sprint4-1217/reward.svg)
