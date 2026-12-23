"""New Life: conservative relocation cash-flow gate. No external calls."""
from math import isfinite

def evaluate(arrival_cash, travel_cost, travel_budget, deposit, daily_cost, days_to_first_pay, monthly_net, monthly_cost, emergency_reserve, written_offer=False, written_housing=False, eligibility_confirmed=False):
    values = locals().copy()
    numeric = [arrival_cash, travel_cost, travel_budget, deposit, daily_cost, days_to_first_pay, monthly_net, monthly_cost, emergency_reserve]
    if any(type(x) not in (int,float) or not isfinite(x) or x < 0 for x in numeric):
        return {"status":"incomplete","reason":"Missing or invalid financial inputs"}
    if int(days_to_first_pay) != days_to_first_pay:
        return {"status":"incomplete","reason":"Paycheck delay must be whole days"}
    remaining = arrival_cash - deposit - daily_cost * days_to_first_pay
    surplus = monthly_net - monthly_cost
    blockers = []
    if arrival_cash > 1000: blockers.append("Arrival budget exceeds ceiling")
    if travel_cost > travel_budget: blockers.append("Travel funding gap")
    if remaining < emergency_reserve: blockers.append("Insufficient cash through first paycheck")
    if surplus <= 0: blockers.append("No sustainable monthly surplus")
    if written_offer is not True: blockers.append("Written offer missing")
    if written_housing is not True: blockers.append("Written housing confirmation missing")
    if eligibility_confirmed is not True: blockers.append("Hiring eligibility unconfirmed")
    return {"status":"blocked" if blockers else "review_ready","blockers":blockers,"cash_before_first_pay":round(remaining,2),"monthly_surplus":round(surplus,2),"arrival_cash_required":round(deposit+daily_cost*days_to_first_pay+emergency_reserve,2),"travel_cost":travel_cost}

if __name__ == "__main__":
    assert evaluate(1000,200,200,200,30,14,2400,1500,200,True,True,True)["status"] == "review_ready"
    assert evaluate(1000,200,200,500,40,14,2400,1500,200,True,True,True)["status"] == "blocked"
    assert evaluate(1000,200,200,None,30,14,2400,1500,200)["status"] == "incomplete"
    assert evaluate(1000,200,200,200,30,14,2400,1500,200)["status"] == "blocked"
