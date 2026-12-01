using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client;
using Raven.Client.Documents;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Server.Config;
using Raven.Server.Documents.Indexes;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Core.Indexing
{
    public class LoadedFieldsComparison : RavenTestBase
    {
        private const string CustomerId = "customers/1";
        private const int OrdersCount = 10;

        private static readonly string CompareLoadedFields = RavenConfiguration.GetKey(x => x.Indexing.CompareLoadedFieldsOnReferenceChange);

        public LoadedFieldsComparison(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void ChangeOfFieldThatIndexDoesNotRead_ShouldNotReindexReferencingDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, CountByCountry<Orders_ByCustomer>(store, "PL"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void ChangeOfMetadataOnly_ShouldNotReindexReferencingDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                using (var session = store.OpenSession())
                {
                    var customer = session.Load<Customer>(CustomerId);
                    session.Advanced.GetMetadataFor(customer)["Reviewed"] = true;
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void ChangeOfFieldThatIndexReads_ShouldReindexReferencingDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Country = "DE");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, CountByCountry<Orders_ByCustomer>(store, "DE"));

                // the new values are the ones to compare with from now on
                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void WithoutTheOption_AnyChangeShouldReindexReferencingDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer(compareLoadedFields: false);
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void OptionSetOnDatabase_ShouldBeUsedByNewIndex(Options options)
        {
            options.ModifyDatabaseRecord += record => record.Settings[CompareLoadedFields] = "true";

            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer(compareLoadedFields: false);
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void OptionSetOnDatabaseAfterIndexWasCreated_ShouldNotBeUsedByThatIndex(Options options)
        {
            options.RunInMemory = false;
            options.Path = NewDataPath();

            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer(compareLoadedFields: false);
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                // all settings are replaced, the existing ones have the path of the database
                var settings = store.Maintenance.Send(new GetDatabaseSettingsOperation(store.Database)).Settings;
                settings[CompareLoadedFields] = "true";
                store.Maintenance.Send(new PutDatabaseSettingsOperation(store.Database, settings));
                ReloadDatabase(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void AfterDatabaseRestart_ShouldStillCompareLoadedFields(Options options)
        {
            options.RunInMemory = false;
            options.Path = NewDataPath();

            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                ReloadDatabase(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));

                ChangeCustomer(store, customer => customer.Country = "DE");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, CountByCountry<Orders_ByCustomer>(store, "DE"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void LoadedDocumentCreatedAfterDocumentsReferencingIt_ShouldReindexThem(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                StoreCustomer(store);
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, CountByCountry<Orders_ByCustomer>(store, "PL"));

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void LoadedDocumentDeletedAndCreatedAgain_ShouldReindexReferencingDocuments(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                using (var session = store.OpenSession())
                {
                    session.Delete(CustomerId);
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(0, CountByCountry<Orders_ByCustomer>(store, "PL"));

                // same values as before the delete
                StoreCustomer(store);
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + 2 * OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, CountByCountry<Orders_ByCustomer>(store, "PL"));

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + 2 * OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void FieldReadOnlyByDocumentIndexedLater_ShouldBeComparedSinceThen(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                // no order reads it yet
                ChangeCustomer(store, customer => customer.Vat = "PL-2");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));

                using (var session = store.OpenSession())
                {
                    session.Store(new Order { CustomerId = CustomerId, IncludeVat = true }, "orders/with-vat");
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                Assert.Equal(1, CountByVat(store, "PL-2"));

                attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Vat = "PL-3");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount + 1, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(1, CountByVat(store, "PL-3"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void FieldReadOnlyWhenAnotherOneIsNull_ShouldBeComparedSinceItIsRead(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomerVatOrName();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                // vat has a value, so the map doesn't get to the name
                ChangeCustomer(store, customer => customer.Name = "Second");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, Count("PL-1"));

                ChangeCustomer(store, customer => customer.Vat = null);
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, Count("Second"));

                ChangeCustomer(store, customer => customer.Name = "Third");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + 2 * OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, Count("Third"));

                int Count(string vatOrName)
                {
                    using (var session = store.OpenSession())
                        return session.Query<Result, Orders_ByCustomerVatOrName>().Count(x => x.Vat == vatOrName);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexReadingMetadataOfLoadedDocument_ShouldReindexReferencingDocumentsOnAnyChange(Options options)
        {
            options.RunInMemory = false;
            options.Path = NewDataPath();

            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomerLastModified();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                // has to be remembered also after the restarts
                for (var i = 0; i < 2; i++)
                {
                    ReloadDatabase(store);
                    Indexes.WaitForIndexing(store);

                    var attempts = GetMapReferenceAttempts(store, index.IndexName);

                    ChangeCustomer(store, customer => customer.Notes = "changed " + i);
                    Indexes.WaitForIndexing(store);

                    Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexReadingMetadataOfDocumentLoadedWithNoTracking_ShouldReindexReferencingDocumentsOnAnyChange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomerAndLastModifiedOfSecondCustomer();
                index.Execute(store);

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Country = "PL" }, CustomerId);
                    session.Store(new Order { CustomerId = CustomerId }, "orders/1");
                    session.Store(new Order { SecondCustomerId = CustomerId }, "orders/2");
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                // changes of the collection loaded with NoTracking aren't handled on their own,
                // the second order is indexed again only together with the documents that loaded the customer in the regular way
                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + 2, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexLoadingAttachmentOfLoadedDocument_ShouldSeeChangedAttachment(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomerAttachment();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                PutAttachment("first");
                Indexes.WaitForIndexing(store);

                Assert.Equal(OrdersCount, CountByContent("first"));

                PutAttachment("second");
                Indexes.WaitForIndexing(store);

                Assert.Equal(OrdersCount, CountByContent("second"));

                void PutAttachment(string content)
                {
                    using (var stream = new MemoryStream(Encoding.UTF8.GetBytes(content)))
                        store.Operations.Send(new PutAttachmentOperation(CustomerId, "note.txt", stream, "text/plain"));
                }

                int CountByContent(string content)
                {
                    using (var session = store.OpenSession())
                        return session.Query<Orders_ByCustomerAttachment.Result, Orders_ByCustomerAttachment>().Count(x => x.Content == content);
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexOutputtingIdOfLoadedDocument_ShouldSeeChangedCasingOfId(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomerStored("Orders/ByCustomerStored", compareLoadedFields: true);
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                Assert.All(GetEntries(store, index.IndexName), entry => Assert.Equal(CustomerId, entry.LoadedId));

                var upperCasedId = CustomerId.ToUpperInvariant();
                StoreCustomer(store, upperCasedId);
                Indexes.WaitForIndexing(store);

                Assert.All(GetEntries(store, index.IndexName), entry => Assert.Equal(upperCasedId, entry.LoadedId));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void MultiMapIndex_ShouldReindexDocumentsOfAllCollectionsReferencingChangedDocument(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new OrdersAndInvoices_ByCustomer();
                index.Execute(store);

                StoreCustomerWithOrders(store);

                using (var session = store.OpenSession())
                {
                    for (var i = 0; i < OrdersCount; i++)
                        session.Store(new Invoice { CustomerId = CustomerId }, "invoices/" + i);

                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));

                ChangeCustomer(store, customer => customer.Country = "DE");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + 2 * OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(2 * OrdersCount, CountByCountry<OrdersAndInvoices_ByCustomer>(store, "DE"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void MapReduceIndex_ShouldReduceAgainOnlyWhenReadFieldChanged(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_CountByCustomerCountry();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, GetCount("PL"));

                ChangeCustomer(store, customer => customer.Country = "DE");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
                Assert.Equal(OrdersCount, GetCount("DE"));
                Assert.Equal(0, GetCount("PL"));

                int GetCount(string country)
                {
                    using (var session = store.OpenSession())
                    {
                        return session.Query<Orders_CountByCustomerCountry.Result, Orders_CountByCustomerCountry>()
                            .Where(x => x.Country == country)
                            .ToList()
                            .Sum(x => x.Count);
                    }
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void SameDocumentLoadedByItsCollectionAndByAllDocs_ShouldCompareFieldsReadInBothWays(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                const string indexName = "Orders/ByTierAndRegion";

                store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
                {
                    Name = indexName,
                    Maps =
                    {
                        @"from order in docs.Orders
                          let byCollection = LoadDocument(order.CustomerId, ""Customers"")
                          let byAllDocs = LoadDocument(order.SecondCustomerId, ""@all_docs"")
                          select new { Tier = byCollection.Tier, Region = byAllDocs.Region }"
                    },
                    Configuration = { [CompareLoadedFields] = "true" }
                }));

                using (var session = store.OpenSession())
                {
                    // the same values, so the fields can't be told apart by the values alone
                    session.Store(new Customer { Tier = 2, Region = 2 }, CustomerId);
                    session.Store(new Order { CustomerId = CustomerId }, "orders/1");
                    session.Store(new Order { SecondCustomerId = CustomerId }, "orders/2");
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                ChangeCustomer(store, customer => customer.Region = 3);
                Indexes.WaitForIndexing(store);

                Assert.Equal(1, Count("Region", 3));

                ChangeCustomer(store, customer => customer.Tier = 3);
                Indexes.WaitForIndexing(store);

                Assert.Equal(1, Count("Tier", 3));

                int Count(string field, int value)
                {
                    using (var session = store.OpenSession())
                        return session.Advanced.DocumentQuery<Order>(indexName).WhereEquals(field, value).Count();
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void MetadataReadByCollectionAndFieldReadByAllDocs_ShouldReindexReferencingDocumentsOnAnyChange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                const string indexName = "Orders/ByLastModifiedAndName";

                store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
                {
                    Name = indexName,
                    Maps =
                    {
                        @"from order in docs.Orders
                          let byCollection = LoadDocument(order.CustomerId, ""Customers"")
                          let byAllDocs = LoadDocument(order.SecondCustomerId, ""@all_docs"")
                          select new { LastModified = MetadataFor(byCollection)[""@last-modified""], Name = byAllDocs.Name }"
                    },
                    Configuration = { [CompareLoadedFields] = "true" }
                }));

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Name = "Customer" }, CustomerId);
                    session.Store(new Order { CustomerId = CustomerId }, "orders/1");
                    session.Store(new Order { SecondCustomerId = CustomerId }, "orders/2");
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, indexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                // both orders reference the customer, all of them are indexed again because of the one that read its metadata
                Assert.Equal(attempts + 2, GetMapReferenceAttempts(store, indexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void LoadedDocumentCreatedAgainInAnotherCollection_ShouldBeLoadedOnlyByNameOfThatCollection(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                const string indexName = "Orders/ByCustomerAndSupplierNames";
                const string id = "parties/1";

                store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
                {
                    Name = indexName,
                    Maps =
                    {
                        @"from order in docs.Orders
                          let customer = LoadDocument(order.CustomerId, ""Customers"")
                          let supplier = LoadDocument(order.SecondCustomerId, ""Suppliers"")
                          select new { CustomerName = customer.Name, SupplierName = supplier.Name }"
                    },
                    Configuration = { [CompareLoadedFields] = "true" }
                }));

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Name = "Name" }, id);
                    session.Store(new Order { CustomerId = id }, "orders/1");
                    session.Store(new Order { SecondCustomerId = id }, "orders/2");
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                Assert.Equal(1, Count("CustomerName"));
                Assert.Equal(0, Count("SupplierName"));

                using (var session = store.OpenSession())
                {
                    session.Delete(id);
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    // same values of the fields that the index reads
                    session.Store(new Supplier { Name = "Name" }, id);
                    session.SaveChanges();
                }

                Indexes.WaitForIndexing(store);

                Assert.Equal(0, Count("CustomerName"));
                Assert.Equal(1, Count("SupplierName"));

                int Count(string field)
                {
                    using (var session = store.OpenSession())
                        return session.Advanced.DocumentQuery<Order>(indexName).WhereEquals(field, "Name").Count();
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void DeletedAttachmentWithKeyLongerThanAnyDocumentId_ShouldNotFailIndexLoadingByAllDocs(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                const string indexName = "Orders/ByAnyDocument";

                var customerId = "customers/" + new string((char)97, 300);
                var attachmentName = new string((char)98, 300) + ".txt";

                store.Maintenance.Send(new PutIndexesOperation(new IndexDefinition
                {
                    Name = indexName,
                    Maps =
                    {
                        @"from order in docs.Orders
                          let loaded = LoadDocument(order.CustomerId, ""@all_docs"")
                          select new { Country = loaded.Country }"
                    },
                    Configuration = { [CompareLoadedFields] = "true" }
                }));

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Country = "PL" }, customerId);
                    session.Store(new Order { CustomerId = customerId }, "orders/1");
                    session.SaveChanges();
                }

                using (var stream = new MemoryStream(Encoding.UTF8.GetBytes("content")))
                    store.Operations.Send(new PutAttachmentOperation(customerId, attachmentName, stream, "text/plain"));

                Indexes.WaitForIndexing(store);

                // its tombstone is one of the tombstones of all documents that the index goes through
                store.Operations.Send(new DeleteAttachmentOperation(customerId, attachmentName));

                Indexes.WaitForIndexing(store);

                using (var session = store.OpenSession())
                    Assert.Equal(1, session.Advanced.DocumentQuery<Order>(indexName).WhereEquals("Country", "PL").Count());
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void JavaScriptIndex_ShouldReindexReferencingDocumentsOnAnyChange(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                var index = new Orders_ByCustomer_JavaScript();
                index.Execute(store);

                StoreCustomerWithOrders(store);
                Indexes.WaitForIndexing(store);

                var attempts = GetMapReferenceAttempts(store, index.IndexName);

                ChangeCustomer(store, customer => customer.Notes = "changed");
                Indexes.WaitForIndexing(store);

                Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, index.IndexName));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task LoadedDocumentChangedBackBeforeItsChangeWasHandled_ShouldReindexDocumentIndexedInBetween(Options options)
        {
            using (var store = GetDocumentStore(options))
            {
                // the index is created while indexing is stopped, so the test runs its batches one by one
                await store.Maintenance.SendAsync(new StopIndexingOperation());

                var index = new Orders_ByCustomer();
                await index.ExecuteAsync(store);

                var database = await GetDatabase(store.Database);
                var indexInstance = database.IndexStore.GetIndex(index.IndexName);

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Country = "PL" }, CustomerId);
                    session.Store(new Customer { Country = "PL" }, "customers/2");
                    session.Store(new Order { CustomerId = CustomerId }, "orders/1");
                    session.SaveChanges();
                }

                RunIndexingBatches(indexInstance);

                // gives the references worker something to handle, so the hook below is called
                ChangeCustomer(store, customer => customer.Notes = "changed", "customers/2");

                indexInstance.ForTestingPurposesOnly().BeforeClosingDocumentsReadTransactionForHandleReferences = () =>
                {
                    indexInstance.ForTestingPurposesOnly().BeforeClosingDocumentsReadTransactionForHandleReferences = null;

                    // not visible for the references worker of this batch, but the map worker indexes the new order with it
                    ChangeCustomer(store, customer => customer.Country = "DE");

                    using (var session = store.OpenSession())
                    {
                        session.Store(new Order { CustomerId = CustomerId }, "orders/2");
                        session.SaveChanges();
                    }
                };

                indexInstance.DoIndexingWork(new IndexingStatsScope(new IndexingRunStats()), CancellationToken.None);

                Assert.Equal(1, CountByCountry<Orders_ByCustomer>(store, "DE"));

                // the references worker is going to see the same values as the ones it handled last time
                ChangeCustomer(store, customer => customer.Country = "PL");

                RunIndexingBatches(indexInstance);

                Assert.Equal(2, CountByCountry<Orders_ByCustomer>(store, "PL"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public async Task DatabaseRestartedInTheMiddleOfReindexingReferencingDocuments_ShouldReindexAllOfThem(Options options)
        {
            const int mapBatchSize = 128; // the minimum allowed map batch size
            const int ordersCount = mapBatchSize + 64;

            options.RunInMemory = false;
            options.Path = NewDataPath();

            using (var store = GetDocumentStore(options))
            {
                // the index is created while indexing is stopped, so the test runs its batches one by one
                await store.Maintenance.SendAsync(new StopIndexingOperation());

                var index = new Orders_ByCustomer();
                index.Configuration[RavenConfiguration.GetKey(x => x.Indexing.MapBatchSize)] = mapBatchSize.ToString();
                await index.ExecuteAsync(store);

                var database = await GetDatabase(store.Database);
                var indexInstance = database.IndexStore.GetIndex(index.IndexName);

                StoreCustomerWithOrders(store, ordersCount);
                RunIndexingBatches(indexInstance);

                ChangeCustomer(store, customer => customer.Country = "DE");

                var stats = new IndexingRunStats();
                Assert.True(indexInstance.DoIndexingWork(new IndexingStatsScope(stats), CancellationToken.None));
                Assert.Equal(mapBatchSize, stats.MapReferenceAttempts);

                // same values of the read fields as the ones that part of the orders was already indexed with
                ChangeCustomer(store, customer => customer.Notes = "changed");

                // the place where the references worker stopped is kept only in memory
                ReloadDatabase(store);
                await store.Maintenance.SendAsync(new StartIndexingOperation());
                Indexes.WaitForIndexing(store);

                Assert.Equal(ordersCount, CountByCountry<Orders_ByCustomer>(store, "DE"));
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexComparingLoadedFields_ShouldHaveSameEntriesAsIndexThatDoesNot(Options options)
        {
            const int customersCount = 6;
            const int rounds = 40;
            const int operationsInRound = 6;

            var random = new Random(357);
            var countries = new[] { "PL", "DE", "IL" };
            var orders = new List<string>();
            var nextOrder = 0;

            using (var store = GetDocumentStore(options))
            {
                var comparing = new Orders_ByCustomerStored("Orders/ByCustomer/Comparing", compareLoadedFields: true);
                var regular = new Orders_ByCustomerStored("Orders/ByCustomer/Regular", compareLoadedFields: false);

                comparing.Execute(store);
                regular.Execute(store);

                for (var round = 0; round < rounds; round++)
                {
                    for (var i = 0; i < operationsInRound; i++)
                        RunRandomOperation();

                    Indexes.WaitForIndexing(store);

                    var expected = GetEntries(store, regular.IndexName).Select(x => x.ToString()).ToList();
                    var actual = GetEntries(store, comparing.IndexName).Select(x => x.ToString()).ToList();

                    Assert.True(expected.SequenceEqual(actual), $"round {round}{Environment.NewLine}expected:{Environment.NewLine}{string.Join(Environment.NewLine, expected)}{Environment.NewLine}actual:{Environment.NewLine}{string.Join(Environment.NewLine, actual)}");
                }

                var comparingAttempts = GetMapReferenceAttempts(store, comparing.IndexName);
                var regularAttempts = GetMapReferenceAttempts(store, regular.IndexName);

                Assert.True(comparingAttempts < regularAttempts, $"comparing: {comparingAttempts}, regular: {regularAttempts}");

                void RunRandomOperation()
                {
                    var customerId = "customers/" + random.Next(customersCount);

                    using (var session = store.OpenSession())
                    {
                        switch (random.Next(12))
                        {
                            case 0:
                            case 1:
                            case 2:
                            case 3:
                                var order = new Order { CustomerId = customerId, IncludeVat = random.Next(2) == 0 };
                                var orderId = "orders/" + nextOrder++;
                                session.Store(order, orderId);
                                orders.Add(orderId);
                                break;

                            case 4:
                                if (orders.Count == 0)
                                    return;

                                var existingOrder = session.Load<Order>(orders[random.Next(orders.Count)]);
                                existingOrder.CustomerId = customerId;
                                existingOrder.IncludeVat = random.Next(2) == 0;
                                break;

                            case 5:
                                if (orders.Count == 0)
                                    return;

                                var index = random.Next(orders.Count);
                                session.Delete(orders[index]);
                                orders.RemoveAt(index);
                                break;

                            case 6:
                                session.Delete(customerId);
                                break;

                            case 7:
                                // creates it, or replaces including the casing of its id
                                var id = random.Next(2) == 0 ? customerId : customerId.ToUpperInvariant();
                                session.Store(new Customer { Country = countries[random.Next(countries.Length)], Vat = "vat-" + random.Next(3), Notes = "notes-" + random.Next(100) }, id);
                                break;

                            default:
                                var customer = session.Load<Customer>(customerId);
                                if (customer == null)
                                    return;

                                switch (random.Next(4))
                                {
                                    case 0:
                                        customer.Country = countries[random.Next(countries.Length)];
                                        break;
                                    case 1:
                                        customer.Vat = "vat-" + random.Next(3);
                                        break;
                                    default:
                                        customer.Notes = "notes-" + random.Next(100);
                                        break;
                                }

                                break;
                        }

                        session.SaveChanges();
                    }
                }
            }
        }

        [RavenTheory(RavenTestCategory.Indexes)]
        [RavenData(SearchEngineMode = RavenSearchEngineMode.All, DatabaseMode = RavenDatabaseMode.Single)]
        public void IndexWithChainedLoadsAndLogicOnLoadedFields_ShouldHaveSameEntriesAsIndexThatDoesNotCompare(Options options)
        {
            const string parentId = "customers/parent";
            const string otherParentId = "customers/other-parent";

            using (var store = GetDocumentStore(options))
            {
                var comparing = new Orders_ByCustomerAndParent("Orders/ByCustomerAndParent/Comparing", compareLoadedFields: true);
                var regular = new Orders_ByCustomerAndParent("Orders/ByCustomerAndParent/Regular", compareLoadedFields: false);

                comparing.Execute(store);
                regular.Execute(store);

                using (var session = store.OpenSession())
                {
                    session.Store(new Customer { Name = "Parent", Country = "PL", Notes = "notes", Tags = new List<string>() }, parentId);
                    session.Store(new Customer { Name = "Other parent", Country = "DE", Notes = "notes", Tags = new List<string>() }, otherParentId);
                    session.Store(new Customer { Name = "Customer", Country = "IL", Vat = "IL-1", Notes = "notes", ParentId = parentId, Tags = new List<string> { "new" } }, CustomerId);
                    session.SaveChanges();
                }

                StoreOrders(store);
                AssertSameEntries();

                // nothing that the map reads
                AssertNotIndexedAgain(() => ChangeCustomer(store, customer => customer.Notes = "changed"));
                AssertNotIndexedAgain(() => ChangeCustomer(store, customer => customer.Notes = "changed", parentId));

                // the map reads the name of the parent only when the customer has no vat,
                // but a field read from any loaded document is compared in all of them
                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.Name = "Parent 2", parentId));

                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.Vat = null));
                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.Name = "Parent 3", parentId));

                // read inside of a lambda
                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.Tags.Add("vip")));

                // the other parent is loaded from now on
                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.ParentId = otherParentId));
                AssertNotIndexedAgain(() => ChangeCustomer(store, customer => customer.Name = "Parent 4", parentId));
                AssertIndexedAgain(() => ChangeCustomer(store, customer => customer.Country = "FR", otherParentId));

                AssertIndexedAgain(() =>
                {
                    using (var session = store.OpenSession())
                    {
                        session.Delete(otherParentId);
                        session.SaveChanges();
                    }
                });

                void AssertNotIndexedAgain(Action write)
                {
                    var attempts = GetMapReferenceAttempts(store, comparing.IndexName);

                    write();
                    AssertSameEntries();

                    Assert.Equal(attempts, GetMapReferenceAttempts(store, comparing.IndexName));
                }

                void AssertIndexedAgain(Action write)
                {
                    var attempts = GetMapReferenceAttempts(store, comparing.IndexName);

                    write();
                    AssertSameEntries();

                    Assert.Equal(attempts + OrdersCount, GetMapReferenceAttempts(store, comparing.IndexName));
                }

                void AssertSameEntries()
                {
                    Indexes.WaitForIndexing(store);

                    var expected = GetEntries(store, regular.IndexName).Select(x => x.ToString()).ToList();
                    var actual = GetEntries(store, comparing.IndexName).Select(x => x.ToString()).ToList();

                    Assert.Equal(OrdersCount, expected.Count);
                    Assert.Equal(expected, actual);
                }
            }
        }

        private static void RunIndexingBatches(Raven.Server.Documents.Indexes.Index index)
        {
            var batches = 0;
            while (index.DoIndexingWork(new IndexingStatsScope(new IndexingRunStats()), CancellationToken.None))
                Assert.True(++batches <= 32, $"the index didn't finish indexing after {batches} batches");
        }

        private static void ReloadDatabase(IDocumentStore store)
        {
            store.Maintenance.Server.Send(new ToggleDatabasesStateOperation(store.Database, disable: true));
            store.Maintenance.Server.Send(new ToggleDatabasesStateOperation(store.Database, disable: false));
        }

        private static long GetMapReferenceAttempts(IDocumentStore store, string indexName)
        {
            return store.Maintenance.Send(new GetIndexStatisticsOperation(indexName)).MapReferenceAttempts ?? 0;
        }

        private static void StoreCustomerWithOrders(IDocumentStore store, int ordersCount = OrdersCount)
        {
            StoreCustomer(store);
            StoreOrders(store, ordersCount);
        }

        private static void StoreCustomer(IDocumentStore store, string id = CustomerId)
        {
            using (var session = store.OpenSession())
            {
                session.Store(new Customer { Name = "Customer", Country = "PL", Vat = "PL-1", Notes = "notes" }, id);
                session.SaveChanges();
            }
        }

        private static void StoreOrders(IDocumentStore store, int ordersCount = OrdersCount)
        {
            using (var session = store.OpenSession())
            {
                for (var i = 0; i < ordersCount; i++)
                    session.Store(new Order { CustomerId = CustomerId }, "orders/" + i);

                session.SaveChanges();
            }
        }

        private static void ChangeCustomer(IDocumentStore store, Action<Customer> change, string id = CustomerId)
        {
            using (var session = store.OpenSession())
            {
                var customer = session.Load<Customer>(id);
                change(customer);
                session.SaveChanges();
            }
        }

        private static int CountByCountry<TIndex>(IDocumentStore store, string country) where TIndex : AbstractCommonApiForIndexes, new()
        {
            using (var session = store.OpenSession())
                return session.Query<Result, TIndex>().Count(x => x.Country == country);
        }

        private static int CountByVat(IDocumentStore store, string vat)
        {
            using (var session = store.OpenSession())
                return session.Query<Result, Orders_ByCustomer>().Count(x => x.Vat == vat);
        }

        private static List<StoredResult> GetEntries(IDocumentStore store, string indexName)
        {
            using (var session = store.OpenSession())
            {
                return session.Query<StoredResult>(indexName)
                    .OrderBy(x => x.OrderId)
                    .ProjectInto<StoredResult>()
                    .ToList();
            }
        }

        private class Customer
        {
            public string Id { get; set; }

            public string Name { get; set; }

            public string Country { get; set; }

            public string Vat { get; set; }

            public string Notes { get; set; }

            public int Tier { get; set; }

            public int Region { get; set; }

            public string ParentId { get; set; }

            public List<string> Tags { get; set; }
        }

        private class Order
        {
            public string Id { get; set; }

            public string CustomerId { get; set; }

            public string SecondCustomerId { get; set; }

            public bool IncludeVat { get; set; }
        }

        private class Supplier
        {
            public string Name { get; set; }
        }

        private class Invoice
        {
            public string CustomerId { get; set; }
        }

        private class Result
        {
            public string Country { get; set; }

            public string Vat { get; set; }
        }

        private class StoredResult
        {
            public string OrderId { get; set; }

            public string LoadedId { get; set; }

            public string Country { get; set; }

            public string Vat { get; set; }

            public override string ToString()
            {
                return $"{OrderId}: {LoadedId}, {Country}, {Vat}";
            }
        }

        private class Orders_ByCustomer : AbstractIndexCreationTask<Order>
        {
            public Orders_ByCustomer() : this(compareLoadedFields: true)
            {
            }

            public Orders_ByCustomer(bool compareLoadedFields)
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new Result
                                {
                                    Country = customer.Country,
                                    Vat = order.IncludeVat ? customer.Vat : null
                                };

                if (compareLoadedFields)
                    Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerVatOrName : AbstractIndexCreationTask<Order>
        {
            public Orders_ByCustomerVatOrName()
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new Result
                                {
                                    Country = customer.Country,
                                    Vat = customer.Vat ?? customer.Name
                                };

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerAndParent : AbstractIndexCreationTask<Order>
        {
            private readonly string _indexName;

            public override string IndexName => _indexName;

            public Orders_ByCustomerAndParent(string indexName, bool compareLoadedFields)
            {
                _indexName = indexName;

                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                where customer != null
                                let parent = LoadDocument<Customer>(customer.ParentId)
                                let name = customer.Vat != null ? customer.Name : parent.Name
                                let kind = customer.Tags.Any(tag => tag == "vip") ? "vip" : "regular"
                                select new StoredResult
                                {
                                    OrderId = order.Id,
                                    LoadedId = customer.Id,
                                    Country = (name ?? "none") + "/" + (parent == null ? "root" : parent.Country),
                                    Vat = kind
                                };

                StoreAllFields(FieldStorage.Yes);

                if (compareLoadedFields)
                    Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerStored : AbstractIndexCreationTask<Order>
        {
            private readonly string _indexName;

            public override string IndexName => _indexName;

            public Orders_ByCustomerStored(string indexName, bool compareLoadedFields)
            {
                _indexName = indexName;

                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new StoredResult
                                {
                                    OrderId = order.Id,
                                    LoadedId = customer.Id,
                                    Country = customer.Country,
                                    Vat = order.IncludeVat ? customer.Vat : null
                                };

                StoreAllFields(FieldStorage.Yes);

                if (compareLoadedFields)
                    Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerLastModified : AbstractIndexCreationTask<Order>
        {
            public Orders_ByCustomerLastModified()
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new
                                {
                                    customer.Country,
                                    LastModified = MetadataFor(customer).Value<DateTime>(Constants.Documents.Metadata.LastModified)
                                };

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerAndLastModifiedOfSecondCustomer : AbstractIndexCreationTask<Order>
        {
            public Orders_ByCustomerAndLastModifiedOfSecondCustomer()
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                let secondCustomer = NoTracking.LoadDocument<Customer>(order.SecondCustomerId, Constants.Documents.Collections.AllDocumentsCollection)
                                select new
                                {
                                    customer.Country,
                                    LastModified = secondCustomer == null ? null : MetadataFor(secondCustomer).Value<string>(Constants.Documents.Metadata.LastModified)
                                };

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomerAttachment : AbstractIndexCreationTask<Order>
        {
            public class Result
            {
                public string Country { get; set; }

                public string Content { get; set; }
            }

            public Orders_ByCustomerAttachment()
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new Result
                                {
                                    Country = customer.Country,
                                    Content = LoadAttachment(customer, "note.txt").GetContentAsString()
                                };

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class OrdersAndInvoices_ByCustomer : AbstractMultiMapIndexCreationTask<Result>
        {
            public OrdersAndInvoices_ByCustomer()
            {
                AddMap<Order>(orders => from order in orders
                                        let customer = LoadDocument<Customer>(order.CustomerId)
                                        select new Result
                                        {
                                            Country = customer == null ? null : customer.Country,
                                            Vat = null
                                        });

                AddMap<Invoice>(invoices => from invoice in invoices
                                            let customer = LoadDocument<Customer>(invoice.CustomerId)
                                            where customer != null
                                            select new Result
                                            {
                                                Country = customer.Country,
                                                Vat = null
                                            });

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_CountByCustomerCountry : AbstractIndexCreationTask<Order, Orders_CountByCustomerCountry.Result>
        {
            public class Result
            {
                public string Country { get; set; }

                public int Count { get; set; }
            }

            public Orders_CountByCustomerCountry()
            {
                Map = orders => from order in orders
                                let customer = LoadDocument<Customer>(order.CustomerId)
                                select new Result
                                {
                                    Country = customer.Country,
                                    Count = 1
                                };

                Reduce = results => from result in results
                                    group result by result.Country
                                    into g
                                    select new Result
                                    {
                                        Country = g.Key,
                                        Count = g.Sum(x => x.Count)
                                    };

                Configuration[CompareLoadedFields] = "true";
            }
        }

        private class Orders_ByCustomer_JavaScript : AbstractJavaScriptIndexCreationTask
        {
            public Orders_ByCustomer_JavaScript()
            {
                Maps = new HashSet<string>
                {
                    @"map('Orders', function (order) {
                        var customer = load(order.CustomerId, 'Customers');
                        return { Country: customer.Country };
                    })"
                };

                Configuration[CompareLoadedFields] = "true";
            }
        }
    }
}
