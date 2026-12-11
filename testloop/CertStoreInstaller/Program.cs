using System.Globalization;
using System.Security.Cryptography.X509Certificates;

var pfxPath = Environment.GetEnvironmentVariable("CERTSTORE__PFXPATH")
    ?? throw new InvalidOperationException("CERTSTORE__PFXPATH не задан.");
var pfxPassword = Environment.GetEnvironmentVariable("CERTSTORE__PFXPASSWORD")
    ?? throw new InvalidOperationException("CERTSTORE__PFXPASSWORD не задан.");
var storeName = Environment.GetEnvironmentVariable("CERTSTORE__STORENAME") ?? "My";
var storeLocationName = Environment.GetEnvironmentVariable("CERTSTORE__STORELOCATION") ?? "CurrentUser";
if (!Enum.TryParse<StoreLocation>(storeLocationName, ignoreCase: true, out var storeLocation))
{
    throw new InvalidOperationException(
        $"CERTSTORE__STORELOCATION '{storeLocationName}' не распознано: допустимы CurrentUser, LocalMachine.");
}

using var certificate = new X509Certificate2(pfxPath, pfxPassword, X509KeyStorageFlags.Exportable);
using var store = new X509Store(storeName, storeLocation);
store.Open(OpenFlags.ReadWrite);
foreach (var existing in store.Certificates.Find(X509FindType.FindByThumbprint, certificate.Thumbprint, validOnly: false))
{
    store.Remove(existing);
}

store.Add(certificate);

Console.WriteLine($"THUMBPRINT={certificate.Thumbprint}");
Console.WriteLine($"SUBJECT={certificate.Subject}");
Console.WriteLine("NOT_AFTER=" + certificate.NotAfter.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture));
Console.WriteLine($"STORE={store.Name}/{store.Location}");
