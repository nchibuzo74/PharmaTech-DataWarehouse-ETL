---Create a clients_base in Silver Schema

create schema if not exists silver;

drop table if exists silver.clients_base;
create table silver.clients_base(
customer_key Serial primary key,  --- I created the name
"Display_Name" varchar(200),  --- Original name
customer_id VARCHAR(100),  --- Original name
customer_name VARCHAR(200),   --- I created the name
"Phone" varchar(200),  --- Original name
"Email" varchar(200),   --- Original name
"Chain_Name" varchar(200),  --- Original name
salesperson varchar(200),  --- I created the name
salesperson_id varchar(100),  --- I created the name
"Address" varchar(500),  --- Original name
---When it was created
_created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,  --- I created the name
_is_active BOOLEAN DEFAULT TRUE   --- I created the name
);

---insert the record from bronze.clients_base into silver.clients_base
insert into silver.clients_base (
"Display_Name", customer_id, customer_name, "Phone", "Email", "Chain_Name", salesperson, salesperson_id, "Address"
)
select 
    "Display_Name", 
    'CUST_' || LEFT(MD5("Name"), 10) AS customer_id, --- "hash" deterministic way of generating a code - like a secret code
    regexp_replace(
        TRIM("Name"),
        '\s+',
        ' ',
        'g'
    ) AS customer_name,
    "Phone", 
    "Email", 
    "Chain_Name", 
	regexp_replace(
        TRIM("Salesperson"),
        '\s+',
        ' ',
        'g'
    ) as salesperson, 
	'SP_' || LEFT(MD5("Salesperson"), 10) as salesperson_id,
    "Address"
from bronze.clients_base;