package adm;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

/**
 * Hệ thống file "file://" cho Spark local trên Windows KHÔNG cần winutils.exe / hadoop.dll.
 *
 * Bản gốc của Hadoop gọi winutils.exe để đặt quyền kiểu Unix (chmod) và gọi hadoop.dll để
 * kiểm tra quyền đọc trước khi liệt kê thư mục. Hai việc đó không cần cho lab chạy trên một máy
 * với một người dùng, nên lớp này bỏ bước đặt quyền và liệt kê thư mục bằng java.io.File.
 * Việc đọc, ghi, đổi tên và checksum vẫn dùng nguyên mã của Hadoop.
 */
public class NoWinutilsFileSystem extends LocalFileSystem {

    public NoWinutilsFileSystem() {
        super(new Raw());
    }

    static class Raw extends RawLocalFileSystem {

        @Override
        public void setPermission(Path p, FsPermission permission) {
            // Bỏ qua: Windows dùng ACL của thư mục cha.
        }

        @Override
        protected boolean mkOneDirWithMode(Path p, File dir, FsPermission permission) throws IOException {
            return dir.mkdir() || dir.isDirectory();
        }

        @Override
        public FileStatus[] listStatus(Path path) throws IOException {
            File local = pathToFile(path);
            if (!local.isDirectory()) {
                return new FileStatus[] {getFileStatus(path)}; // ném FileNotFoundException nếu không có
            }
            String[] names = local.list();
            if (names == null) {
                throw new IOException("Không liệt kê được thư mục: " + local);
            }
            Arrays.sort(names);
            List<FileStatus> found = new ArrayList<>();
            for (String name : names) {
                try {
                    found.add(getFileStatus(new Path(path, new Path(null, null, name))));
                } catch (FileNotFoundException vanished) {
                    // File bị đổi tên/xóa giữa lúc liệt kê: bỏ qua, giống bản gốc.
                }
            }
            return found.toArray(new FileStatus[0]);
        }
    }
}
