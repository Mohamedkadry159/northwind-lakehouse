"""Raw input schemas.

Bronze keeps every column as a string: it is a faithful copy of the extract, so
it can absorb a new column or a bad value without failing. Typing happens in
silver, where a bad value is a data quality event worth reporting.
"""

ORDERS = """
    OrderID string, CustomerID string, EmployeeID string, OrderDate string,
    RequiredDate string, ShippedDate string, ShipVia string, Freight string,
    ShipName string, ShipAddress string, ShipCity string, ShipRegion string,
    ShipPostalCode string, ShipCountry string
"""

ORDER_DETAILS = """
    OrderID string, ProductID string, UnitPrice string, Quantity string,
    Discount string
"""

PRODUCTS = """
    ProductID string, ProductName string, SupplierID string, CategoryID string,
    QuantityPerUnit string, UnitPrice string, UnitsInStock string,
    UnitsOnOrder string, ReorderLevel string, Discontinued string
"""

CATEGORIES = """
    CategoryID string, CategoryName string, Description string
"""

BRONZE_SCHEMAS = {
    "orders": ORDERS,
    "order_details": ORDER_DETAILS,
    "products": PRODUCTS,
    "categories": CATEGORIES,
}
