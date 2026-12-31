# Should SunCulture lower the pre-sale cutoff from 0.50 to 0.40?

**Kenya credit review · 31 December 2026**

Imagine two customers applying for a pump. One scores 0.49 and the other scores 0.51. Today, the first gets a Positive result and the second gets a Negative. When we look back at customers on either side of that line, how different were their repayments?

We started with 2,350 first-time PAYG customers in Kenya. The Salesforce migration helped us add 4,888 more with known repayment histories. That gives us **7,238 customers**. Of those, 2,198 fell at least 60 days behind within six months of their first due date. We call that PAR60.

**My recommendation is to keep 0.50 for now and test extra credit reviews for customers scoring above 0.40 through 0.50.** To see why, let’s look at where those 2,198 cases fell.

## Where did repayment trouble start to rise?

We grouped customers by their corrected pre-sale score and counted how many reached PAR60. Each band includes its upper limit, so someone scoring exactly 0.40 stays in the band ending at 0.40.

| Pre-sale score | Customers | Reached PAR60 | PAR60 rate |
|---|---:|---:|---:|
| Up to 0.20 | 2,248 | 502 | 22.33% |
| Above 0.20 to 0.30 | 2,409 | 730 | 30.30% |
| Above 0.30 to 0.35 | 818 | 287 | 35.09% |
| Above 0.35 to 0.40 | 592 | 225 | 38.01% |
| **Above 0.40 to 0.45** | **453** | **175** | **38.63%** |
| **Above 0.45 to 0.50** | **322** | **116** | **36.02%** |
| Above 0.50 to 0.60 | 264 | 101 | 38.26% |
| Above 0.60 | 132 | 62 | 46.97% |
| **All customers** | **7,238** | **2,198** | **30.37%** |

At the low end, about 22 in every 100 customers reached PAR60. By the time we get to the band just below 0.40, that rises to 38 in every 100.

Now look at what happens as we cross 0.40. The rate barely moves, from 38.01% to 38.63%. It then falls to 36.02% before rising to 38.26% just above 0.50. Higher scores generally mean more risk, but there’s no clear jump at either cutoff.

## The 775 customers who decide the question

Moving the cutoff changes the result for just one group. Everyone at or below 0.40 stays Positive. Everyone above 0.50 stays Negative. That leaves 775 customers in the middle.

| Score group | Customers | Reached PAR60 | PAR60 rate | At a 0.40 cutoff |
|---|---:|---:|---:|---|
| 0.40 or below | 6,067 | 1,744 | 28.75% | Stay Positive |
| **Above 0.40 to 0.50** | **775** | **291** | **37.55%** | **Move to Negative** |
| Above 0.50 | 396 | 163 | 41.16% | Stay Negative |

Here’s the strongest reason to lower the cutoff. **The middle group’s repayment history looks closer to the group we already flag.** About 38 in every 100 reached PAR60, compared with 41 above 0.50 and 29 at or below 0.40.

So how much would moving those 775 customers actually change the picture for Credit?

## How can we flag 291 more cases and barely change the rate?

At 0.50, we flag 396 customers. Among them are 163 of the 2,198 customers who reached PAR60. Lowering the cutoff to 0.40 brings another 291 cases into view, taking the total to 454.

That’s a meaningful increase for Credit. Now look at the customers who remain Positive.

| What changes? | Keep 0.50 | Lower to 0.40 |
|---|---:|---:|
| Customers flagged for review | 396 | 1,171 |
| PAR60 cases flagged | 163 | 454 |
| Share of all PAR60 cases flagged | 7.42% | 20.66% |
| Customers remaining Positive | 6,842 | 6,067 |
| PAR60 cases among them | 2,035 | 1,744 |
| **PAR60 rate among them** | **29.74%** | **28.75%** |

Of the 775 customers who move out of the Positive group, **291 reached PAR60 and 484 did not**. Both leave the calculation. And 1,744 customers who reached PAR60 still sit at or below 0.40.

Put another way, for every 100 customers left on the Positive side, we go from about 30 reaching PAR60 to about 29. Meanwhile, Credit would have nearly three times as many files to review if it reviewed every flag.

## Did adding Salesforce history change how well the models ranked risk?

Both models scored higher on the larger sample. We measure this with AUC, which tells us how often the model gives a higher risk score to a customer who reached PAR60 than to one who didn’t.

| Model | Original 2,350 customers | All 7,238 customers |
|---|---:|---:|
| Primary v4 | 0.569 | 0.592 |
| Shadow | 0.580 | 0.605 |

The models stayed the same. What changed was the mix of customers. When we limited both samples to customers with at least 15 survey answers and a credit report from the 90 days before scoring, both AUCs dipped slightly. We can’t say the models got better at predicting risk at the time of application.

## What should we do with a score of 0.49?

Go back to the two customers applying for a pump. The groups around 0.49 and 0.51 had similar repayment histories. That gives Credit a reason to look more closely at the first customer too. It still leaves us with a practical question. Would that extra review prevent enough losses to be worth the cost?

Keep 0.50 and set aside a fixed number of extra reviews each week. Randomly select applicants scoring above 0.40 through 0.50 for those reviews. Let the rest of that group follow the usual process.

Track how many applicants buy, how long decisions take and what each review costs. Once customers have six months of repayment history, compare credit losses and earnings across the two groups.

**Move to 0.40 only if the losses avoided cover the extra review costs and the earnings from sales we give up.** We know how many more customers we would flag. We still need to learn how many losses we could prevent.

---

*About the numbers.* We replayed the corrected Kenya primary v4 model on booked accounts outside model development. The shadow model does not set the decision. Only 249 customers had both survey and credit report dates on or before the sale day. These results describe historical repayments. They cannot establish exactly what Credit knew when it made each decision.

[Earlier credit review — Pre-sale scores and repayment risk](PRE_SALE_CREDIT_MODEL_STORY.md)
