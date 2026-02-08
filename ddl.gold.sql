----Create a Gold Schema and it's table

drop schema if exists gold;

create schema gold;

---Create an invoice table
drop table if exists gold.fact_invoice;
create table gold.fact_invoice as
select row_number() over(order by invoice_date asc, invoice_number asc) as invoice_key_, ---Surrogate key
invoice_number, 
regexp_replace(
        TRIM(partner_name),
        '\s+',
        ' ',
        'g'
    ) as client_name, 
	regexp_replace(
        TRIM(salesperson_name),
        '\s+',
        ' ',
        'g'
    ) as sales_team, 
	invoice_status, amount_due, amount_total, invoice_date, created_date,
invoice_origin
from silver.silver_invoice;

---select * from gold.fact_invoice where salesperson_name is null
----Retrieve the clients_base
--select * from bronze.clients_base;
---select * from gold.fact_invoice

-----Create dimension table (dim_customer)
drop table if exists gold.dim_customer;
select row_number() over(order by base.rn asc) as customer_key, ---Surrogate Key
client_id, client_name, salesteam_id, sales_team
into gold.dim_customer
from (
select row_number() over(partition by customer_id order by customer_id asc, salesperson_id asc) as rn,
customer_id as client_id, customer_name as client_name, salesperson_id as salesteam_id, salesperson as sales_team
FROM silver.clients_base
) as base
where base.rn = 1;

---
--order by 1 asc
--where customer_id = 'CUST_11365e0837';

---select * from gold.dim_customer;
/*
select customer_name, count(*) as h
from silver.clients_base
group by customer_name
order by count(*) desc;
*/


----Create fact table (sales) and add salesperson and salesperson_id and customer_id to the table
---clean the customer_name and salesperson columns
drop table if exists gold.fact_sales;
with sales_clean as (
select row_number() over(order by creation_date asc, order_reference asc) as sales_key_,
order_reference,
regexp_replace(
        TRIM(customer_name),
        '\s+',
        ' ',
        'g'
    ) as client_name,
customer_id,
regexp_replace(
        TRIM(salesperson_name),
        '\s+',
        ' ',
        'g'
    ) as sales_team,
salesperson_id,total_amount,
order_date,creation_date
from silver.silver_sales
)
---Final Result
select sc.sales_key_, sc.order_reference as order_id, creation_date, sc.client_name,
case when sc.customer_id is null then dc.client_id else sc.customer_id end as client_id,
sc.sales_team as platform_type,
case when sc.salesperson_id is null then dc.salesteam_id else sc.salesperson_id end as salesteam_id, 
dc.sales_team, order_date
into gold.fact_sales
from sales_clean as sc
left join gold.dim_customer as dc
on sc.client_name = dc.client_name;