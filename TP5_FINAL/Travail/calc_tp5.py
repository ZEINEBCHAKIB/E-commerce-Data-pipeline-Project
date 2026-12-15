import csv, sys
from datetime import datetime as D
A = sys.argv[1]
f = lambda s: D.strptime(s, '%Y-%m-%d %H:%M')
rd = lambda n: list(csv.DictReader(open(f'{A}/{n}', encoding='utf-8-sig'), delimiter=';'))
rh = {r['ID']: r['Depart_UTC'] for r in rd('A05_RH.csv')}
iam = {r['ID']: r for r in rd('A06_IAM.csv')}
arr = f('2026-11-15 18:00'); ok = 0
print('K1 - rapprochement RH (A05) / IAM (A06) par ID, seuil 48 h')
for i, dep in rh.items():
    rev = iam[i]['Revocation_UTC']
    h = ((f(rev) if rev else arr) - f(dep)).total_seconds() / 3600
    c = h <= 48; ok += c
    print(f"  {i}  depart {dep}  revocation {rev or '(aucune, actif)':17}  delai {h:5.0f} h{' (minimal)' if not rev else ''}  {'C' if c else 'NC'}")
print(f'  Taux = {ok}/{len(rh)} x 100 = {ok/len(rh)*100:.0f} %')
b = rd('A07_restauration.csv')[1]
print(f"K2 - {b['ID']} : RTO {b['Duree_h']} h (cible <= 4) -> {'C' if float(b['Duree_h'])<=4 else 'NC'} ; RPO {b['Age_point_h']} h (cible <= 24) -> {'C' if float(b['Age_point_h'])<=24 else 'NC'}")
