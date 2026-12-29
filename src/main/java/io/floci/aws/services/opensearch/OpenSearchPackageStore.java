package io.floci.aws.services.opensearch;

import io.floci.aws.core.common.StripedLocks;
import io.floci.aws.core.storage.AccountAwareStorageBackend;
import io.floci.aws.core.storage.StorageFactory;
import io.floci.aws.services.opensearch.model.OpenSearchPackage;
import io.floci.aws.services.opensearch.model.OpenSearchPackage.Association;
import io.floci.aws.services.opensearch.model.OpenSearchPackage.PackageFile;
import io.floci.aws.services.opensearch.model.OpenSearchPackage.Version;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import tools.jackson.core.type.TypeReference;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** The packages, their associations with domains, and the files of the dictionary versions still in use. */
@ApplicationScoped
public class OpenSearchPackageStore {

    private final AccountAwareStorageBackend<OpenSearchPackage> packages;
    private final AccountAwareStorageBackend<PackageFile> files;
    private final StripedLocks locks = new StripedLocks(64);

    @Inject
    public OpenSearchPackageStore(StorageFactory storageFactory) {
        this.packages = storageFactory.create("opensearch", "opensearch-packages.json",
                new TypeReference<Map<String, OpenSearchPackage>>() {});
        this.files = storageFactory.create("opensearch", "opensearch-package-files.json",
                new TypeReference<Map<String, PackageFile>>() {});
    }

    /** The monitor over one account's packages in a Region, which a change holds from its checks to its writes. */
    Object lock(String accountId, String region) {
        return locks.lockFor(accountId + "/" + region);
    }

    List<OpenSearchPackage> list(String accountId, String region) {
        return packages.scanForAccount(accountId, key -> key.startsWith(region + "::"));
    }

    Optional<OpenSearchPackage> find(String accountId, String region, String id) {
        return packages.getForAccount(accountId, key(region, id));
    }

    /** Stores the package, and removes the files of versions that are neither its current one nor a domain's. */
    void put(OpenSearchPackage stored) {
        packages.putForAccount(stored.ownerId(), key(stored.region(), stored.id()), stored);
        for (Version version : stored.versions()) {
            if (!version.equals(stored.current()) && stored.associations().values().stream()
                    .noneMatch(association -> association.version() == version.number())) {
                files.deleteForAccount(stored.ownerId(), fileKey(stored, version.number()));
            }
        }
    }

    void putFile(OpenSearchPackage owner, int version, byte[] content) {
        files.putForAccount(owner.ownerId(), fileKey(owner, version), new PackageFile(content));
    }

    Optional<byte[]> file(OpenSearchPackage owner, int version) {
        return files.getForAccount(owner.ownerId(), fileKey(owner, version)).map(PackageFile::content);
    }

    void delete(OpenSearchPackage deleted) {
        packages.deleteForAccount(deleted.ownerId(), key(deleted.region(), deleted.id()));
        deleted.versions().forEach(version ->
                files.deleteForAccount(deleted.ownerId(), fileKey(deleted, version.number())));
    }

    /** Ends the associations of a domain that was deleted. */
    void releaseDomain(String accountId, String region, String domainName) {
        synchronized (lock(accountId, region)) {
            for (OpenSearchPackage associated : list(accountId, region)) {
                if (associated.associations().containsKey(domainName)) {
                    Map<String, Association> left = new HashMap<>(associated.associations());
                    left.remove(domainName);
                    put(associated.withAssociations(left));
                }
            }
        }
    }

    /** The dictionaries a domain's node reads, by package ID, each in the version the domain uses. */
    Map<String, byte[]> dictionaries(String accountId, String region, String domainName) {
        Map<String, byte[]> dictionaries = new LinkedHashMap<>();
        for (OpenSearchPackage associated : list(accountId, region)) {
            Association association = associated.associations().get(domainName);
            if (association != null) {
                file(associated, association.version())
                        .ifPresent(content -> dictionaries.put(associated.id(), content));
            }
        }
        return dictionaries;
    }

    private static String key(String region, String id) {
        return region + "::" + id;
    }

    private static String fileKey(OpenSearchPackage owner, int version) {
        return key(owner.region(), owner.id()) + "::" + version;
    }
}
