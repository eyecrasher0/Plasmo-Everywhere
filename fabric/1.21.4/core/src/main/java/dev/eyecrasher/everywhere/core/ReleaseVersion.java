package dev.eyecrasher.everywhere.core;

import java.math.BigInteger;

/** Semantic version ordering for the update notice. Unknown text never triggers a notice. */
public final class ReleaseVersion {
    private static final String FORMAT="[0-9]{1,6}\\.[0-9]{1,6}\\.[0-9]{1,6}(-[0-9A-Za-z-]{1,16}(\\.[0-9A-Za-z-]{1,16}){0,3})?";
    private ReleaseVersion() {}
    public static boolean valid(String value) { return value!=null && value.length()<=64 && value.matches(FORMAT); }
    public static boolean newer(String candidate,String current) {
        return valid(candidate) && valid(current) && compare(candidate,current)>0;
    }
    static int compare(String left,String right) {
        String[] a=left.split("-",2),b=right.split("-",2);
        int core=parts(a[0].split("\\."),b[0].split("\\."));
        if(core!=0)return core;
        // A finished release is newer than any of its own betas.
        if(a.length!=b.length)return a.length<b.length?1:-1;
        return a.length==1?0:parts(a[1].split("\\."),b[1].split("\\."));
    }
    private static int parts(String[] a,String[] b) {
        for(int n=0;n<Math.min(a.length,b.length);n++) {
            boolean x=a[n].matches("[0-9]+"),y=b[n].matches("[0-9]+");
            int order=x && y?new BigInteger(a[n]).compareTo(new BigInteger(b[n])):x!=y?(x?-1:1):a[n].compareTo(b[n]);
            if(order!=0)return order;
        }
        return Integer.compare(a.length,b.length);
    }
}
