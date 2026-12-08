import pandas as pd
df = pd.read_csv("hotel_bookings.csv")
df = df[df.is_canceled == 0]
df["arrivee"] = pd.to_datetime(df.arrival_date_year.astype(str) + "-" +
                               df.arrival_date_month + "-" +
                               df.arrival_date_day_of_month.astype(str), format="%Y-%B-%d")
df["nuits"] = df.stays_in_weekend_nights + df.stays_in_week_nights

# une ligne par nuit occupée
lignes = [(r.hotel, r.arrivee + pd.Timedelta(days=i))
          for r in df.itertuples() for i in range(r.nuits)]
occ = pd.DataFrame(lignes, columns=["hotel", "nuit"]).groupby(["hotel", "nuit"]).size()
print(occ.groupby("hotel").max())