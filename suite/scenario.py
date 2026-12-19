"""Rotation des cartes du test Spark de cinq minutes."""

def ordinary_card(position):
    block,i=divmod(position,300)
    if not 0<=block<25 or i%12==0:
        raise ValueError("Position hors scénario ou réservée à une rafale")
    # 275 paiements ordinaires par bloc, répartis sur 399 cartes.
    # C0500 est réservée à la première alerte.
    return f"C{101+(275*block+i-1-i//12)%399:04d}"
