from pyspark.sql.functions import col
class QualityError(Exception): pass
def enforce_not_null(df, cols, max_null_ratio_pct=0.0):
    total = df.count()
    for c in cols:
        nulls = df.filter(col(c).isNull()).count()
        if 100.0*nulls/max(total,1) > max_null_ratio_pct:
            raise QualityError(f"Coluna '{c}' com nulos acima do limite.")
    return df
def enforce_non_negative(df, cols):
    for c in cols:
        if df.filter(col(c)<0).count()>0: raise QualityError(f"Negativos em '{c}'.")
    return df
def enforce_allowed_values(df, colname, allowed):
    if df.filter(~col(colname).isin(allowed)).count()>0: raise QualityError(f"Valores fora da lista em '{colname}'.")
    return df
def enforce_unique_combination(df, cols):
    if df.select(*cols).distinct().count()!=df.count(): raise QualityError(f"Combinação única violada: {cols}.")
    return df
