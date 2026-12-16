{# Mirrors src/drop_radar/keys.py::build_product_key — Python and SQL must agree, because the
   matcher writes product_key in Python and every mart joins on it here.
   `<brand_key>:<UPPER_SKU>`  e.g.  chrome_hearts:CH-FSR-8 #}
{% macro product_key(brand_column, sku_column) -%}
    trim(regexp_replace(lower(trim({{ brand_column }})), '[^a-z0-9]+', '_', 'g'), '_')
    || ':' || upper(trim({{ sku_column }}))
{%- endmacro %}
