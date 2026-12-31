-------------------------Validation------------------------------------------------------
select * from bronze.bronze_sales order by "Creation Date(create_date)" desc;

select *
from silver.silver_sales
order by creation_date desc;

select *
from gold.fact_invoice
order by created_date desc;

select * from bronze.clients_base;

select *
from silver.clients_base;

select *
from gold.fact_sales
order by order_date desc;

select * from gold.dim_customer where client_id = '<customer_id_here>';
------------------------------------------------------------------
-- Replace '<customer_name_here>' with a real customer name when running locally
select *
from silver.clients_base
where customer_name = '<customer_name_here>'
------------------------------------------------------------------

-------------------------------------------------------------------
with verify as (
select *,
case when wq.customer_name = wq.customer_name_ then 'true' else 'false' end as validation
from (
select *, regexp_replace(
        TRIM(customer_name),
        '\s+',
        ' ',
        'g'
    ) as customer_name_
from silver.silver_sales
) as wq
)
select *, length(customer_name) as f_1, length(customer_name_) as f_2
from verify where validation = 'false';
---------------------------------------------------

---------------------------------------------------
select invoice_number, count(*) as f
from silver.silver_invoice
group by invoice_number
having count(*) > 1;

select *
from silver.silver_invoice
where invoice_number = '/'
limit 3;

select *
from bronze.bronze_invoice
where "Number(name)" = '/'
limit 3;
