# Databricks notebook source
# MAGIC %pip install jinja2
# MAGIC %restart_python

# COMMAND ----------

# DBTITLE 1,Import Template
from jinja2 import Template

# COMMAND ----------

# DBTITLE 1,Parameters
parameters = [
    {
        "table" : "azure_cat.silver.factstream",
        "alias" : "factstream",
        "cols" : "factstream.stream_id, factstream.listen_duration"
    },
    {
        "table" : "azure_cat.silver.dimuser",
        "alias" : "dimuser",
        "cols" : "dimuser.user_id, dimuser.user_name",
        "condition" : "factstream.user_id = dimuser.user_id"
    },
    {
        "table" : "azure_cat.silver.dimtrack",
        "alias" : "dimtrack",
        "cols" : "dimtrack.track_id, dimtrack.track_name",
        "condition" : "factstream.track_id = dimtrack.track_id"
    }
]

# COMMAND ----------

# DBTITLE 1,Query template
query_text = """

            SELECT 
                {% for param in parameters %}
                    {{ param.cols }} 
                        {% if not loop.last %}
                            , 
                        {% endif %}
                {% endfor %}
            FROM 
                {% for param in parameters %}
                    {% if loop.first %}
                        {{ param['table'] }} AS {{ param['alias'] }}
                    {% endif %}
                {% endfor %}
                {% for param in parameters %}
                    {% if not loop.first %}
                    LEFT JOIN 
                        {{ param['table'] }} AS {{ param['alias'] }} 
                    ON 
                        {{ param['condition'] }}
                    {% endif %}
                {% endfor %}
            
"""

# COMMAND ----------

# DBTITLE 1,Render query
jinja_sql_str = Template(query_text)
query = jinja_sql_str.render(parameters=parameters)
print(query)

# COMMAND ----------

# DBTITLE 1,Run query
display(spark.sql(query))